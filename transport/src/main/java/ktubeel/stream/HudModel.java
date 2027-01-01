package ktubeel.stream;

import java.util.function.ToIntFunction;

/**
 * State and layout of the in-game traffic overlay (F3+K).
 *
 * <p>Modes cycle DETAILED -> COMPACT -> OFF. Rates are sampled once per second
 * from the current {@link SessionStats}; the layout is rebuilt when the sample
 * or the connection status changes, so drawing only copies cached cells.</p>
 */
public final class HudModel {

    public enum Mode { OFF, DETAILED, COMPACT }

    private Mode mode = Mode.OFF;
    private final TrafficWindow baseRx = new TrafficWindow();
    private final TrafficWindow baseTx = new TrafficWindow();
    private final TrafficWindow wireRx = new TrafficWindow();
    private final TrafficWindow wireTx = new TrafficWindow();
    private final HudTable table = new HudTable();
    private SessionStats bound;
    private long nextSample = Long.MIN_VALUE;
    private boolean lastRecovering;
    private long lastResumptions = -1;
    private boolean lastFallback;
    private boolean lastEnded;
    private boolean lastHaveRx;

    public Mode mode() {
        return mode;
    }

    public HudTable table() {
        return table;
    }

    /** Switches to the next mode and forces a fresh layout on the next update. */
    public void cycleMode() {
        mode = mode == Mode.OFF ? Mode.DETAILED : mode == Mode.DETAILED ? Mode.COMPACT : Mode.OFF;
        table.clear();
        nextSample = Long.MIN_VALUE;
    }

    /**
     * Advances sampling and rebuilds the table when needed.
     *
     * @param stats      connection to display, may be null
     * @param font       measures a string in GUI pixels
     * @param nowMillis  current wall clock time
     */
    public void update(SessionStats stats, ToIntFunction<String> font, long nowMillis) {
        if (mode == Mode.OFF) {
            table.clear();
            return;
        }
        if (stats != bound) {
            bound = stats;
            baseRx.reset();
            baseTx.reset();
            wireRx.reset();
            wireTx.reset();
            nextSample = Long.MIN_VALUE;
            lastResumptions = -1;
            lastRecovering = false;
            lastFallback = false;
            lastEnded = false;
            lastHaveRx = false;
        }
        boolean recovering = stats != null && stats.recovering();
        long resumptions = stats == null ? 0 : stats.resumptions();
        boolean fallback = stats != null && stats.rawFallback();
        boolean ended = stats != null && stats.ended();
        boolean haveRx = stats != null && stats.hasServerStats();
        boolean statusChanged = recovering != lastRecovering || resumptions != lastResumptions
                || fallback != lastFallback || ended != lastEnded || haveRx != lastHaveRx;
        if (nowMillis < nextSample && !statusChanged && table.size() > 0) {
            return;
        }
        if (stats != null && nowMillis >= nextSample) {
            nextSample = nowMillis + 1000L;
            if (haveRx) {
                baseRx.sample(nowMillis, stats.vanillaRx());
                wireRx.sample(nowMillis, stats.serverWireRx());
            } else {
                // No gateway baseline (old gateway): still show the measured
                // download bytes until the first stats record arrives.
                wireRx.sample(nowMillis, stats.wireRx());
            }
            baseTx.sample(nowMillis, stats.vanillaTx());
            wireTx.sample(nowMillis, stats.wireTx());
        }
        lastRecovering = recovering;
        lastResumptions = resumptions;
        lastFallback = fallback;
        lastEnded = ended;
        lastHaveRx = haveRx;

        table.clear();
        if (stats == null) {
            table.message("Ktubeel：尚未建立连接", HudTable.MUTED);
        } else if (!stats.ktubeel()) {
            table.message("Ktubeel：原始透传（未启用优化）", HudTable.MUTED);
            table.message("对端不支持 Ktubeel 或为旧网关", HudTable.MUTED);
        } else {
            layout(stats, recovering, resumptions, fallback, ended, nowMillis);
        }
        table.measure(font);
    }

    private void layout(SessionStats stats, boolean recovering, long resumptions,
                        boolean fallback, boolean ended, long nowMillis) {
        String title = "Ktubeel（" + stats.transport() + "）  已连接 " + TrafficFormat.duration(nowMillis - stats.openedAt());
        if (recovering) {
            title += "  | 链路中断，等待重连…";
        } else if (resumptions > 0) {
            title += "  | 已自动恢复 " + resumptions + " 次";
        }
        boolean haveRx = stats.hasServerStats();
        table.message(title, HudTable.TITLE);
        if (ended) {
            table.message("连接已断开", HudTable.MUTED);
        }
        if (fallback) {
            table.message("已回退原始透传（检测到加密），不再统计节省", HudTable.WARN);
            return;
        }
        if (!haveRx) {
            table.message("等待网关上报原版下载流量（需 1.1.0 网关）", HudTable.MUTED);
        }

        double baseRxRate = haveRx ? baseRx.rate() : 0;
        double baseTxRate = baseTx.rate();
        double wireRxRate = wireRx.rate();
        double wireTxRate = wireTx.rate();
        long baseRxBytes = haveRx ? stats.vanillaRx() : 0;
        long baseTxBytes = stats.vanillaTx();
        long wireRxBytes = haveRx ? stats.serverWireRx() : stats.wireRx();
        long wireTxBytes = stats.wireTx();
        double baseRate = haveRx ? baseRxRate + baseTxRate : 0;
        double wireRate = wireRxRate + wireTxRate;
        long baseTotal = haveRx ? baseRxBytes + baseTxBytes : 0;
        long wireTotal = wireRxBytes + wireTxBytes;

        table.gap(3);
        if (mode == Mode.COMPACT) {
            if (!haveRx) {
                table.message("总带宽  " + TrafficFormat.mbps(wireRate) + "（原版预估等待网关上报）", HudTable.TEXT);
            } else {
                String change = savingSuffix(baseRate, wireRate);
                table.message("总带宽  " + TrafficFormat.mbps(wireRate)
                        + "（原版预估 " + TrafficFormat.mbps(baseRate) + change + "）",
                        rateColor(baseRate, wireRate));
            }
            if (!haveRx) {
                table.message("节省统计：等待网关上报", HudTable.MUTED);
            } else {
                long saved = baseTotal - wireTotal;
                if (saved >= 0) {
                    table.message("预计节省  " + TrafficFormat.bytes(saved), HudTable.GOOD);
                } else {
                    table.message("额外开销  " + TrafficFormat.bytes(-saved), HudTable.WARN);
                }
            }
            return;
        }

        table.add(new String[]{"数据流", "原版预估", "当前实测", "节省率"},
                new int[]{HudTable.MUTED, HudTable.MUTED, HudTable.MUTED, HudTable.MUTED});
        comparison("下载速率", baseRxRate, wireRxRate, FORMAT_RATE);
        comparison("上传速率", baseTxRate, wireTxRate, FORMAT_RATE);
        comparison("总带宽", baseRate, wireRate, FORMAT_MBPS);
        comparison("累计下载", baseRxBytes, wireRxBytes, FORMAT_BYTES);
        comparison("累计上传", baseTxBytes, wireTxBytes, FORMAT_BYTES);
        comparison("合计流量", baseTotal, wireTotal, FORMAT_BYTES);

        table.gap(3);
        if (!haveRx) {
            table.message("节省统计：等待网关上报", HudTable.MUTED);
        } else {
            long saved = baseTotal - wireTotal;
            if (saved >= 0) {
                table.message("预计节省 " + TrafficFormat.bytes(saved), HudTable.GOOD);
            } else {
                table.message("额外开销 " + TrafficFormat.bytes(-saved), HudTable.WARN);
            }
        }
        long refs = stats.references();
        if (refs > 0) {
            table.message("重复包引用 " + refs + " 次（替代 " + TrafficFormat.bytes(stats.referencedBytes()) + "）",
                    HudTable.MUTED);
        }
        if (resumptions > 0) {
            table.message("会话恢复 " + resumptions + " 次", HudTable.MUTED);
        }
    }

    private static final int FORMAT_RATE = 0;
    private static final int FORMAT_MBPS = 1;
    private static final int FORMAT_BYTES = 2;

    private void comparison(String label, double baseline, double actual, int format) {
        String estimate = baseline > 0 ? format(format, baseline) : "-";
        String measured = format(format, actual);
        String saving;
        int savingColor;
        if (baseline <= 0) {
            saving = "-";
            savingColor = HudTable.TEXT;
        } else {
            double fraction = (baseline - actual) / baseline;
            saving = TrafficFormat.percent(baseline - actual, baseline);
            savingColor = fraction < 0 ? HudTable.WARN : fraction == 0 ? HudTable.TEXT : HudTable.GOOD;
        }
        table.add(new String[]{label, estimate, measured, saving},
                new int[]{HudTable.TEXT, HudTable.MUTED, HudTable.TEXT, savingColor});
    }

    private static String format(int format, double value) {
        if (format == FORMAT_RATE) {
            return TrafficFormat.rate(value);
        }
        if (format == FORMAT_MBPS) {
            return TrafficFormat.mbps(value);
        }
        return TrafficFormat.bytes(value);
    }

    private static String savingSuffix(double baseline, double actual) {
        if (baseline <= 0) {
            return "";
        }
        double fraction = (baseline - actual) / baseline;
        if (fraction > 0) {
            return "，节省 " + String.format(java.util.Locale.ROOT, "%.1f%%", fraction * 100);
        }
        if (fraction < 0) {
            return "，增加 " + String.format(java.util.Locale.ROOT, "%.1f%%", -fraction * 100);
        }
        return "";
    }

    private static int rateColor(double baseline, double actual) {
        if (baseline <= 0 || baseline == actual) {
            return HudTable.TEXT;
        }
        return actual > baseline ? HudTable.WARN : HudTable.GOOD;
    }
}
