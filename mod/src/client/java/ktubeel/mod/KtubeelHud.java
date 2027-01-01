package ktubeel.mod;

import ktubeel.stream.HudModel;
import ktubeel.stream.HudTable;
import ktubeel.stream.SessionStats;

import net.minecraft.client.Minecraft;
import net.minecraft.client.gui.GuiGraphicsExtractor;

/**
 * In-game traffic overlay, toggled with F3+K.
 *
 * <p>Shows what the current Ktubeel connection actually costs compared to the
 * vanilla connection: per-second rates, cumulative bytes, the savings ratio,
 * how many packets were replaced by references and how often the session was
 * resumed after a drop. Only the local connection's own counters are used.</p>
 */
public final class KtubeelHud {

    private static final HudModel MODEL = new HudModel();
    private static final int BACKGROUND = 0x90000000;

    private KtubeelHud() {
    }

    /** Cycles the overlay: detailed -> compact -> hidden. */
    public static void toggle() {
        MODEL.cycleMode();
    }

    public static void render(GuiGraphicsExtractor graphics) {
        if (MODEL.mode() == HudModel.Mode.OFF) {
            return;
        }
        Minecraft minecraft = Minecraft.getInstance();
        if (minecraft.player == null) {
            return;
        }
        if (minecraft.gui.hud.isHidden() || minecraft.gui.screen() != null
                || minecraft.getDebugOverlay().showDebugScreen()) {
            return;
        }
        MODEL.update(SessionStats.current(), minecraft.font::width, System.currentTimeMillis());
        HudTable table = MODEL.table();
        if (table.size() == 0) {
            return;
        }
        float scale = table.scale(graphics.guiWidth(), graphics.guiHeight());
        if (scale <= 0) {
            return;
        }
        graphics.nextStratum();
        graphics.pose().pushMatrix();
        graphics.pose().scale(scale, scale);
        graphics.fill(0, 0, table.width(), table.height(), BACKGROUND);
        for (int r = 0; r < table.size(); r++) {
            HudTable.Row row = table.row(r);
            for (int c = 0; c < row.columns(); c++) {
                graphics.text(minecraft.font, row.cell(c), row.x(c), row.y(), row.color(c), true);
            }
        }
        graphics.pose().popMatrix();
    }
}
