package ktubeel.stream;

import java.util.ArrayList;
import java.util.List;
import java.util.function.ToIntFunction;

/**
 * Font independent text table for the in-game traffic overlay.
 *
 * <p>The overlay fills the table with strings and colours, measures it once
 * with the game's font and then only draws each cell at its cached position.
 * Rows are either a single left-aligned message or a four column comparison
 * (label, baseline, measured, saving) with the numeric columns right-aligned.</p>
 */
public final class HudTable {

    public static final int TITLE = 0xFFFFFFFF;
    public static final int TEXT = 0xFFE0E0E0;
    public static final int MUTED = 0xFFAAAAAA;
    public static final int GOOD = 0xFF55FF55;
    public static final int WARN = 0xFFFFAA00;

    public static final int LINE_HEIGHT = 10;
    public static final int PAD_X = 5;
    public static final int PAD_Y = 4;
    private static final int COL_GAP = 8;

    /** One laid-out row. */
    public static final class Row {
        private final String[] cells;
        private final int[] colors;
        private final int[] xs;
        private final int[] widths;
        private final int gapBefore;
        private int y;

        Row(String[] cells, int[] colors, int gapBefore) {
            this.cells = cells;
            this.colors = colors;
            this.xs = new int[cells.length];
            this.widths = new int[cells.length];
            this.gapBefore = gapBefore;
        }

        public int columns() {
            return cells.length;
        }

        public String cell(int column) {
            return cells[column];
        }

        public int color(int column) {
            return colors[column];
        }

        public int x(int column) {
            return xs[column];
        }

        public int y() {
            return y;
        }
    }

    private final List<Row> rows = new ArrayList<>();
    private int pendingGap;
    private int width;
    private int height;

    public void clear() {
        rows.clear();
        pendingGap = 0;
        width = 0;
        height = 0;
    }

    public int size() {
        return rows.size();
    }

    public Row row(int index) {
        return rows.get(index);
    }

    public int width() {
        return width;
    }

    public int height() {
        return height;
    }

    /** Requests extra vertical space before the next added row. */
    public void gap(int pixels) {
        if (pixels > pendingGap) {
            pendingGap = pixels;
        }
    }

    /** Adds a single left-aligned message line. */
    public void message(String text, int color) {
        add(new String[]{text}, new int[]{color});
    }

    /** Adds a row of cells with one colour per cell. */
    public void add(String[] cells, int[] colors) {
        if (cells.length != colors.length) {
            throw new IllegalArgumentException("cells and colors differ in length");
        }
        rows.add(new Row(cells, colors, pendingGap));
        pendingGap = 0;
    }

    /** Measures all rows with the given font width function and caches positions. */
    public void measure(ToIntFunction<String> font) {
        width = 0;
        height = 0;
        if (rows.isEmpty()) {
            return;
        }
        int columns = 0;
        for (Row row : rows) {
            columns = Math.max(columns, row.columns());
        }
        int[] colWidth = new int[columns];
        int widestLine = 0;
        for (Row row : rows) {
            if (row.columns() == 1) {
                widestLine = Math.max(widestLine, font.applyAsInt(row.cells[0]));
            }
            for (int i = 0; i < row.columns(); i++) {
                row.widths[i] = font.applyAsInt(row.cells[i]);
                colWidth[i] = Math.max(colWidth[i], row.widths[i]);
            }
        }
        if (columns > 1) {
            // Keep the numeric columns steady while digits change.
            colWidth[columns - 1] = Math.max(colWidth[columns - 1], font.applyAsInt("100.0%"));
            if (columns > 2) {
                colWidth[1] = Math.max(colWidth[1], font.applyAsInt("888.8 MiB/s"));
                colWidth[2] = Math.max(colWidth[2], font.applyAsInt("888.8 MiB/s"));
            }
        }
        int tableWidth = PAD_X * 2;
        for (int i = 0; i < columns; i++) {
            tableWidth += colWidth[i];
            if (i > 0) {
                tableWidth += COL_GAP;
            }
        }
        width = Math.max(tableWidth, widestLine + PAD_X * 2);

        int y = PAD_Y;
        for (Row row : rows) {
            y += row.gapBefore;
            row.y = y;
            if (row.columns() == 1) {
                row.xs[0] = PAD_X;
            } else {
                row.xs[0] = PAD_X;
                int edge = PAD_X + colWidth[0];
                for (int i = 1; i < row.columns(); i++) {
                    edge += COL_GAP + colWidth[i];
                    row.xs[i] = edge - row.widths[i];
                }
            }
            y += LINE_HEIGHT;
        }
        height = y + PAD_Y;
    }

    /** Scale that keeps the whole table on screen, at most 1. */
    public float scale(int guiWidth, int guiHeight) {
        if (width <= 0 || height <= 0 || guiWidth <= 8 || guiHeight <= 8) {
            return 0;
        }
        return Math.min(1f, Math.min((guiWidth - 8f) / width, (guiHeight - 8f) / height));
    }
}
