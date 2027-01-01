package ktubeel.stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.function.ToIntFunction;

import org.junit.jupiter.api.Test;

/** Tests the traffic overlay model and its pure formatting helpers. */
class HudModelTest {

    private static final ToIntFunction<String> FONT = text -> text.length() * 6;

    private static boolean hasRow(HudTable table, String fragment) {
        for (int r = 0; r < table.size(); r++) {
            HudTable.Row row = table.row(r);
            for (int c = 0; c < row.columns(); c++) {
                if (row.cell(c).contains(fragment)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static int indexOf(HudTable table, String fragment) {
        for (int r = 0; r < table.size(); r++) {
            HudTable.Row row = table.row(r);
            for (int c = 0; c < row.columns(); c++) {
                if (row.cell(c).contains(fragment)) {
                    return r;
                }
            }
        }
        throw new AssertionError("no row containing " + fragment);
    }

    @Test
    void windowComputesRollingRateAndResetsOnCounterRegression() {
        TrafficWindow window = new TrafficWindow();
        window.sample(1000, 1000);
        assertEquals(0.0, window.rate(), 1e-9);
        window.sample(2000, 2000);
        assertEquals(1000.0, window.rate(), 1e-9);
        window.sample(3000, 4000);
        assertEquals(1500.0, window.rate(), 1e-9);
        window.sample(4000, 100);
        assertEquals(0.0, window.rate(), 1e-9);
    }

    @Test
    void formattingUsesBinaryUnitsAndStablePercentages() {
        assertEquals("512 B", TrafficFormat.bytes(512));
        assertEquals("1.00 KiB", TrafficFormat.bytes(1024));
        assertEquals("12.0 KiB/s", TrafficFormat.rate(12_288));
        assertEquals("97.2%", TrafficFormat.percent(972, 1000));
        assertEquals("-", TrafficFormat.percent(1, 0));
        assertEquals("0.068 Mbps", TrafficFormat.mbps(8500));
        assertEquals("45s", TrafficFormat.duration(45_000));
        assertEquals("8m39s", TrafficFormat.duration(519_000));
        assertEquals("1h02m", TrafficFormat.duration(3_720_000));
    }

    @Test
    void detailedAndCompactModesReportSavings() {
        HudModel model = new HudModel();
        SessionStats stats = SessionStats.open("UDP");
        long t0 = stats.openedAt();
        assertEquals(HudModel.Mode.OFF, model.mode());
        model.cycleMode();
        assertEquals(HudModel.Mode.DETAILED, model.mode());

        stats.addWireRx(50_000);
        stats.recordServerStats(1_000_000);
        stats.addVanillaTx(5_000);
        stats.addWireTx(3_000);
        stats.addReference(4_096);
        model.update(stats, FONT, t0);
        assertTrue(model.table().width() > 0);

        stats.addWireRx(50_000);
        stats.recordServerStats(2_000_000);
        stats.addVanillaTx(5_000);
        stats.addWireTx(3_000);
        model.update(stats, FONT, t0 + 1000);
        HudTable table = model.table();
        assertTrue(hasRow(table, "数据流"));
        assertTrue(hasRow(table, "下载速率"));
        assertTrue(hasRow(table, "合计流量"));
        assertTrue(hasRow(table, "预计节省"));
        assertTrue(hasRow(table, "重复包引用 1 次"));
        assertTrue(hasRow(table, "94.7%"));
        // Columns of the comparison rows are right-aligned to common edges.
        HudTable.Row header = table.row(indexOf(table, "数据流"));
        HudTable.Row download = table.row(indexOf(table, "下载速率"));
        assertEquals(4, download.columns());
        assertEquals(header.x(3) + FONT.applyAsInt(header.cell(3)),
                download.x(3) + FONT.applyAsInt(download.cell(3)));
        assertTrue(hasRow(table, "977 KiB/s"));
        assertTrue(hasRow(table, "48.8 KiB/s"));
        assertTrue(hasRow(table, "1.82 MiB"));

        model.cycleMode();
        assertEquals(HudModel.Mode.COMPACT, model.mode());
        model.update(stats, FONT, t0 + 2000);
        assertTrue(hasRow(model.table(), "总带宽"));
        assertTrue(hasRow(model.table(), "预计节省"));
        assertFalse(hasRow(model.table(), "下载速率"));

        model.cycleMode();
        assertEquals(HudModel.Mode.OFF, model.mode());
        model.update(stats, FONT, t0 + 3000);
        assertEquals(0, model.table().size());
        stats.finish();
    }


    @Test
    void waitsForGatewayBaselineAndKeepsHonestNegativeSavings() {
        HudModel model = new HudModel();
        model.cycleMode();
        SessionStats stats = SessionStats.open("TCP");
        long t0 = stats.openedAt();
        stats.addVanillaTx(500);
        stats.addWireTx(300);
        model.update(stats, FONT, t0);
        assertTrue(hasRow(model.table(), "等待网关上报"));
        assertFalse(hasRow(model.table(), "预计节省 "));
        assertTrue(hasRow(model.table(), "Ktubeel（TCP）"));

        stats.addVanillaTx(500);
        stats.addWireTx(600);
        model.update(stats, FONT, t0 + 1000);
        // Upload baseline is the real vanilla socket bytes, so a larger record
        // stream shows as negative saving instead of a fake saving.
        assertTrue(hasRow(model.table(), "500 B/s"));
        assertTrue(hasRow(model.table(), "600 B/s"));
        assertTrue(hasRow(model.table(), "-20.0%"));

        stats.recordServerStats(1_000_000);
        model.update(stats, FONT, t0 + 1010);
        assertFalse(hasRow(model.table(), "等待网关上报"));
        assertTrue(hasRow(model.table(), "预计节省"));
        stats.finish();
    }


    private static String cell(HudTable table, String rowFragment, int column) {
        return table.row(indexOf(table, rowFragment)).cell(column);
    }

    @Test
    void downloadBaselineAndMeasuredBytesStayPairedDuringBursts() {
        HudModel model = new HudModel();
        model.cycleMode();
        SessionStats stats = SessionStats.open("UDP");
        long t0 = stats.openedAt();
        stats.addWireRx(100_000);
        stats.recordServerStats(200_000);
        model.update(stats, FONT, t0);

        stats.addWireRx(50_000);
        stats.recordServerStats(1_200_000);
        model.update(stats, FONT, t0 + 1000);
        assertEquals("95.0%", cell(model.table(), "下载速率", 3));

        // A burst of wire bytes arrives before the next gateway stats report.
        stats.addWireRx(5_000_000);
        model.update(stats, FONT, t0 + 2000);
        // Both download columns still refer to the same stats snapshot, so the
        // burst cannot make the rate row look like negative savings.
        assertEquals("95.0%", cell(model.table(), "下载速率", 3));

        stats.recordServerStats(7_200_000);
        // Not 7.2M: only 6.5M of gateway baseline is matched by paired wire,
        // so keep numbers coherent for the next sample.
        stats.addWireRx(0);
        model.update(stats, FONT, t0 + 3000);
        assertFalse(cell(model.table(), "下载速率", 3).startsWith("-"));
        stats.finish();
    }

    @Test
    void fallbackAndRawConnectionsExplainWhyNoSavingsAreShown() {
        HudModel model = new HudModel();
        model.cycleMode();

        SessionStats raw = SessionStats.openRaw("TCP");
        model.update(raw, FONT, raw.openedAt());
        assertTrue(hasRow(model.table(), "原始透传"));
        assertTrue(hasRow(model.table(), "未启用优化"));
        raw.finish();

        SessionStats stats = SessionStats.open("TCP");
        stats.addWireRx(10_000);
        stats.recordServerStats(10_000);
        model.update(stats, FONT, stats.openedAt());
        assertTrue(hasRow(model.table(), "Ktubeel（TCP）"));
        stats.markRawFallback();
        model.update(stats, FONT, stats.openedAt() + 10);
        assertTrue(hasRow(model.table(), "检测到加密"));
        stats.finish();
        model.update(stats, FONT, stats.openedAt() + 20);
        assertTrue(hasRow(model.table(), "连接已断开"));
    }
}
