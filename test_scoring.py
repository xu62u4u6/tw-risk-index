"""單元測試：驗證 5 大類計分邏輯、警報狀態過濾與燈號門檻。"""

import unittest

from tw_risk_index import (
    classify_band,
    parse_jwc_pdf_text,
    score_ca_travel,
    score_gpsjam_ratio,
    score_ioda_alerts,
    score_jp_mofa,
    score_polymarket_prob,
    score_tpe_cancel_rate,
    score_tsm_adr_premium,
    score_uk_fcdo,
    score_us_advisory,
    score_usdt_premium,
)


class TestScoring(unittest.TestCase):
    def test_diplomatic_four_countries(self):
        self.assertEqual(score_us_advisory("Taiwan - Level 1: Exercise Normal Precautions", "")[0], 0.0)
        self.assertEqual(score_us_advisory("Taiwan - Level 3: Reconsider Travel", "Authorized Departure")[0], 9.0)
        self.assertEqual(score_us_advisory("Taiwan - Level 3: Reconsider Travel", "Ordered Departure")[0], 10.0)
        self.assertEqual(score_jp_mofa({1: 0, 2: 0, 3: 0, 4: 0}), (0.0, 0))
        self.assertEqual(score_jp_mofa({1: 1, 2: 0, 3: 1, 4: 0}), (5.5, 3))
        self.assertEqual(score_jp_mofa({1: 0, 2: 0, 3: 0, 4: 1}), (7.0, 4))
        self.assertEqual(score_uk_fcdo([]), 0.0)
        self.assertEqual(score_uk_fcdo(["avoid_all_travel_to_whole_country"]), 4.0)
        self.assertEqual(score_ca_travel(0), 0.0)
        self.assertEqual(score_ca_travel(2), 2.5)
        self.assertEqual(score_ca_travel(3), 4.0)

    def test_jwc_pdf_parser(self):
        ok, score, info = parse_jwc_pdf_text("JWLA-035 16th September 2026\nJWC Listed Areas\nBlack Sea")
        self.assertTrue(ok)
        self.assertEqual(score, 0.0)
        self.assertEqual(info["circular_ref"], "JWLA-035")

        ok2, score2, info2 = parse_jwc_pdf_text("JWLA-036 1st January 2027\nJWC Listed Areas\nTaiwan Strait")
        self.assertTrue(ok2)
        self.assertEqual(score2, 8.0)
        self.assertTrue(info2["hits"])

        ok3, _, _ = parse_jwc_pdf_text("unreadable garbled stream")
        self.assertFalse(ok3)

    def test_physical_infra(self):
        self.assertEqual(score_tpe_cancel_rate(0.0), 0.0)
        self.assertEqual(score_tpe_cancel_rate(15.0), 3.0)
        self.assertEqual(score_tpe_cancel_rate(40.0), 8.0)

        # IODA: 歷史警報若已有更新的 normal 紀錄應歸零
        recovered = [
            {"datasource": "bgp", "time": 100, "level": "critical"},
            {"datasource": "bgp", "time": 200, "level": "normal"},
        ]
        self.assertEqual(score_ioda_alerts(recovered)[0], 0.0)
        single_crit = [{"datasource": "bgp", "time": 100, "level": "critical"}]
        self.assertEqual(score_ioda_alerts(single_crit)[0], 4.0)
        multi_crit = [
            {"datasource": "bgp", "time": 100, "level": "critical"},
            {"datasource": "ping-slash24", "time": 100, "level": "critical"},
        ]
        self.assertEqual(score_ioda_alerts(multi_crit)[0], 7.0)

        self.assertEqual(score_gpsjam_ratio(0.0), 0.0)
        self.assertEqual(score_gpsjam_ratio(15.0), 2.5)
        self.assertEqual(score_gpsjam_ratio(35.0), 5.0)

    def test_polymarket_and_capital_flight(self):
        self.assertEqual(score_polymarket_prob(0.0), 0.0)
        self.assertEqual(score_polymarket_prob(0.10), 3.6)
        self.assertEqual(score_polymarket_prob(0.50), 14.5)
        self.assertEqual(score_polymarket_prob(0.80), 18.0)

        self.assertEqual(score_usdt_premium(0.5), 0.0)
        self.assertEqual(score_usdt_premium(3.0), 3.5)
        self.assertEqual(score_usdt_premium(6.0), 7.0)
        self.assertEqual(score_tsm_adr_premium(7.0, drop_5d_pct=2.0), 0.0)
        self.assertEqual(score_tsm_adr_premium(5.0, drop_5d_pct=9.0), 2.0)
        self.assertEqual(score_tsm_adr_premium(-10.0, drop_5d_pct=0.0), 5.0)

    def test_bands(self):
        self.assertEqual(classify_band(5.0)[0], "GREEN")
        self.assertEqual(classify_band(30.0)[0], "YELLOW")
        self.assertEqual(classify_band(55.0)[0], "ORANGE")
        self.assertEqual(classify_band(80.0)[0], "RED")


if __name__ == "__main__":
    unittest.main()
