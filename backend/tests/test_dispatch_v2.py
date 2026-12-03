"""关联协议 v2 切换窗口测试。

覆盖场景：存量投递迁移、旧领取与新绑定共存、单一可执行身份、错绑运单拒绝、
新旧两种入口交接签收、迁移中断可续、重启不重复派发、旧回执可查。
"""

import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from fastapi import HTTPException

from app.dispatch_feature import (
    BindingRequest,
    Delivery,
    HandoffRequest,
    Lease,
    Receipt,
    acknowledge,
    bind,
    claim,
    database,
    enqueue,
    find_by_reference,
    get_binding,
    get_handoff,
    handoff,
    jobs,
    list_handoffs,
    migrate,
    protocol,
)


class ProtocolV2Tests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(
            patch.dict(os.environ, {"DISPATCH_DB": str(Path(temp) / "deliveries.db")})
        )

    # ── 主场景：旧领取与新绑定一起穿过切换窗口，两种入口完成签收 ──

    def test_cutover_window_old_claim_and_new_binding_then_signoff(self):
        # 切换前：旧客户端按原 reference 投递，旧员工已领未确认
        old_job = enqueue(Delivery(reference="RADIO-017", message="发送排期"))
        self.assertIsNone(old_job["waybill_no"])
        waiting_job = enqueue(Delivery(reference="RADIO-016", message="待领取一票"))
        lease = claim(Lease(worker="老员工A"))
        self.assertEqual(lease["id"], old_job["id"])

        # 迁移上线：已领/未领/完成状态分别统计，凭证补齐协议版本
        report = migrate()
        self.assertEqual(report["protocol_version"], "v2")
        self.assertEqual(report["newly_migrated"], 2)
        self.assertEqual(report["claimed"], 1)
        self.assertEqual(report["waiting"], 1)
        self.assertEqual(report["done"], 0)
        self.assertEqual(protocol()["protocol_version"], "v2")

        # 迁移中断后继续：重复执行不重复迁移、不动已领任务
        self.assertEqual(migrate()["newly_migrated"], 0)
        self.assertEqual(jobs()[1]["state"], "执行中")
        rad17 = find_by_reference("RADIO-017")
        self.assertEqual(rad17["state"], "执行中")
        self.assertEqual(rad17["worker"], "老员工A")

        # 新员工通过 v2 入口绑定同一投递、同一运单
        bound = bind(old_job["id"], BindingRequest(worker="新员工B", waybill_no="WB-017"))
        self.assertEqual(bound["reference"], "RADIO-017")
        self.assertEqual(bound["waybill_no"], "WB-017")
        self.assertEqual(bound["bind_version"], "v2")
        self.assertEqual(bound["binding"]["worker"], "新员工B")
        self.assertTrue(bound["binding"]["bind_token"])
        self.assertEqual(bound["binding"]["handoff_action"], "签收交接")

        # 同一任务只有一个可执行身份：他人绑定被拒；本人重复绑定幂等
        with self.assertRaises(HTTPException) as error:
            bind(old_job["id"], BindingRequest(worker="新员工C", waybill_no="WB-017"))
        self.assertEqual(error.exception.status_code, 409)
        again = bind(old_job["id"], BindingRequest(worker="新员工B", waybill_no="WB-017"))
        self.assertEqual(again["binding"]["bind_token"], bound["binding"]["bind_token"])

        # 旧客户端按原 reference 找回同一受理编号与运单身份
        found = find_by_reference("RADIO-017")
        self.assertEqual(found["id"], old_job["id"])
        self.assertEqual(found["waybill_no"], "WB-017")

        # 旧入口（租约凭证）向收货方交接，读取凭证核验实际货单
        receipt = handoff(
            old_job["id"],
            HandoffRequest(receiver="收货方赵"),
            authorization=f"Bearer {lease['token']}",
        )
        self.assertEqual(receipt["reference"], "RADIO-017")
        self.assertEqual(receipt["waybill_no"], "WB-017")
        self.assertEqual(receipt["worker"], "新员工B")
        self.assertTrue(receipt["code"].startswith("HND-"))

        # 新入口（绑定凭证）再交接：同一票只返回同一张回执，不重复签收
        repeat = handoff(
            old_job["id"],
            HandoffRequest(receiver="收货方赵"),
            authorization=f"Bearer {bound['binding']['bind_token']}",
        )
        self.assertEqual(repeat["code"], receipt["code"])

        # 已送达任务不会被重新派发给新人
        with self.assertRaises(HTTPException) as error:
            claim(Lease(worker="新员工D", waybill_no="WB-017"))
        self.assertEqual(error.exception.status_code, 409)

        # 新版调度按运单/原编号查到完成交接的那票
        self.assertEqual(len(list_handoffs(waybill_no="WB-017")), 1)
        self.assertEqual(list_handoffs(reference="RADIO-017")[0]["id"], receipt["id"])
        self.assertEqual(get_handoff(old_job["id"])["code"], receipt["code"])

        # 未领任务迁移后仍可继续处理：v2 绑定并由新入口签收
        waiting = bind(waiting_job["id"], BindingRequest(worker="新员工B", waybill_no="WB-016"))
        receipt2 = handoff(
            waiting_job["id"],
            HandoffRequest(),
            authorization=f"Bearer {waiting['binding']['bind_token']}",
        )
        self.assertEqual(receipt2["waybill_no"], "WB-016")
        self.assertEqual(receipt2["code"], receipt["code"].replace("0001", "0002"))

    # ── 绑定错运单不能获得签收资格 ──

    def test_wrong_waybill_binding_rejected_without_qualification(self):
        job = enqueue(Delivery(reference="RADIO-017", message="发送排期", waybill_no="WB-017"))
        other = enqueue(Delivery(reference="RADIO-018", message="另一票"))

        # 运单与凭证不一致：拒绝且不产生绑定
        with self.assertRaises(HTTPException) as error:
            bind(job["id"], BindingRequest(worker="新员工B", waybill_no="WB-999"))
        self.assertEqual(error.exception.status_code, 409)
        self.assertIsNone(get_binding(job["id"])["binding"])

        # 同一运单不能关联到第二个投递
        with self.assertRaises(HTTPException) as error:
            bind(other["id"], BindingRequest(worker="新员工B", waybill_no="WB-017"))
        self.assertEqual(error.exception.status_code, 409)
        self.assertIsNone(get_binding(other["id"])["binding"])

        # 没有绑定/运单身份的任务不能向收货方交接
        with self.assertRaises(HTTPException) as error:
            handoff(other["id"], HandoffRequest(), authorization="Bearer anything")
        self.assertEqual(error.exception.status_code, 409)

        # 正确绑定后才拿到签收资格
        ok = bind(other["id"], BindingRequest(worker="新员工B", waybill_no="WB-018"))
        receipt = handoff(
            other["id"], HandoffRequest(),
            authorization=f"Bearer {ok['binding']['bind_token']}",
        )
        self.assertEqual(receipt["waybill_no"], "WB-018")

    def test_duplicate_waybill_enqueue_conflicts(self):
        enqueue(Delivery(reference="RADIO-017", message="发送排期", waybill_no="WB-017"))
        with self.assertRaises(HTTPException) as error:
            enqueue(Delivery(reference="RADIO-018", message="另一票", waybill_no="WB-017"))
        self.assertEqual(error.exception.status_code, 409)
        # 原投递按原编号重投仍返回同一受理编号
        replay = enqueue(Delivery(reference="RADIO-017", message="发送排期", waybill_no="WB-017"))
        self.assertEqual(replay["waybill_no"], "WB-017")

    # ── 交接凭证校验 ──

    def test_handoff_requires_valid_bearer_token(self):
        job = enqueue(Delivery(reference="RADIO-017", message="发送排期", waybill_no="WB-017"))
        bound = bind(job["id"], BindingRequest(worker="新员工B", waybill_no="WB-017"))

        with self.assertRaises(HTTPException) as error:
            handoff(job["id"], HandoffRequest(), authorization=None)
        self.assertEqual(error.exception.status_code, 401)
        with self.assertRaises(HTTPException) as error:
            handoff(job["id"], HandoffRequest(), authorization="Bearer forged")
        self.assertEqual(error.exception.status_code, 401)
        # 别的任务的绑定凭证不能用于本任务
        other = enqueue(Delivery(reference="RADIO-018", message="另一票", waybill_no="WB-018"))
        with self.assertRaises(HTTPException) as error:
            handoff(other["id"], HandoffRequest(),
                    authorization=f"Bearer {bound['binding']['bind_token']}")
        self.assertEqual(error.exception.status_code, 401)

    def test_expired_lease_releases_task_and_blocks_handoff(self):
        job = enqueue(Delivery(reference="RADIO-017", message="发送排期", waybill_no="WB-017"))
        lease = claim(Lease(worker="老员工A"))
        # 租约到期（模拟 60 秒后）
        with database() as conn:
            conn.execute("UPDATE deliveries SET expires=? WHERE id=?",
                         (time.time() - 1, job["id"]))
        with self.assertRaises(HTTPException) as error:
            handoff(job["id"], HandoffRequest(), authorization=f"Bearer {lease['token']}")
        self.assertEqual(error.exception.status_code, 401)
        # 到期后任务可被重新领取，旧 ack 同样失效
        with self.assertRaises(HTTPException) as error:
            acknowledge(job["id"], Receipt(token=lease["token"]))
        self.assertEqual(error.exception.status_code, 409)
        new_lease = claim(Lease(worker="新员工B"))
        self.assertEqual(new_lease["id"], job["id"])

    # ── 运单定向领取（旧入口的 v2 过渡能力）──

    def test_claim_by_waybill_is_idempotent_for_same_worker(self):
        job = enqueue(Delivery(reference="RADIO-017", message="发送排期", waybill_no="WB-017"))
        lease = claim(Lease(worker="老员工A", waybill_no="WB-017"))
        self.assertEqual(lease["id"], job["id"])
        # 同一员工重复领取返回同一租约
        same = claim(Lease(worker="老员工A", waybill_no="WB-017"))
        self.assertEqual(same["token"], lease["token"])
        # 租约有效时他人不能领取该运单
        with self.assertRaises(HTTPException) as error:
            claim(Lease(worker="新员工B", waybill_no="WB-017"))
        self.assertEqual(error.exception.status_code, 409)

    # ── 旧确认路径与已完成旧回执可查 ──

    def test_old_ack_path_kept_and_completed_receipt_queryable(self):
        job = enqueue(Delivery(reference="RADIO-017", message="检查回执"))
        lease = claim(Lease(worker="老员工A"))
        migrate()
        with self.assertRaises(HTTPException) as error:
            acknowledge(job["id"], Receipt(token="stale"))
        self.assertEqual(error.exception.status_code, 409)
        acknowledge(job["id"], Receipt(token=lease["token"]))

        # 旧入口确认后的完成状态可按原编号与列表查询
        self.assertEqual(find_by_reference("RADIO-017")["state"], "已完成")
        self.assertEqual(jobs()[0]["state"], "已完成")
        # 重启视角：已完成的任务不再进入领取队列
        with self.assertRaises(HTTPException) as error:
            claim(Lease(worker="新人"))
        self.assertEqual(error.exception.status_code, 409)
        # 旧路径没有交接回执时查询返回 404，而不是伪造一张
        with self.assertRaises(HTTPException) as error:
            get_handoff(job["id"])
        self.assertEqual(error.exception.status_code, 404)
        # 重投相同编号仍返回同一条已完成记录
        self.assertEqual(enqueue(Delivery(reference="RADIO-017", message="检查回执"))["state"],
                         "已完成")

    def test_v2_bind_token_works_with_legacy_ack_endpoint(self):
        job = enqueue(Delivery(reference="RADIO-017", message="发送排期"))
        migrate()
        bound = bind(job["id"], BindingRequest(worker="新员工B", waybill_no="WB-017"))
        result = acknowledge(job["id"], Receipt(token=bound["binding"]["bind_token"]))
        self.assertEqual(result["state"], "已完成")

    # ── 迁移可中断、可重启：已送达不重发，未领继续可领 ──

    def test_migration_resumes_after_restart_without_redelivery(self):
        done_job = enqueue(Delivery(reference="RADIO-001", message="已完成票"))
        open_job = enqueue(Delivery(reference="RADIO-002", message="未领取票"))
        lease = claim(Lease(worker="老员工A"))
        acknowledge(done_job["id"], Receipt(token=lease["token"]))

        # 模拟迁移中断：只写入台账、行迁移未完成
        with database() as conn:
            conn.execute(
                "INSERT INTO migration_meta(key,value) VALUES('protocol_version','v2')"
            )
        partial = migrate()
        self.assertEqual(partial["newly_migrated"], 2)
        self.assertEqual(partial["done"], 1)
        self.assertEqual(partial["waiting"], 1)

        # 重启后再迁移：幂等无新增；已完成票不会被重新派发，未领票仍可领取
        self.assertEqual(migrate()["newly_migrated"], 0)
        next_lease = claim(Lease(worker="新员工B"))
        self.assertEqual(next_lease["id"], open_job["id"])
        self.assertEqual(find_by_reference("RADIO-001")["state"], "已完成")
