package lud.io;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Objects;

import org.apache.hadoop.io.WritableComparable;

/**
 * Composite key representing either a matrix row {@code (row, "")} or an element
 * {@code (row, col)}. Comparisons order numeric tokens numerically so row/column
 * {@code "2"} sorts before {@code "10"}.
 */
public class TextPair implements WritableComparable<TextPair> {

    private String t1;
    private String t2;

    public TextPair() {
        this.t1 = "";
        this.t2 = "";
    }

    public TextPair(String t1, String t2) {
        this.t1 = t1 == null ? "" : t1;
        this.t2 = t2 == null ? "" : t2;
    }

    public String getFirst() {
        return this.t1;
    }

    public String getSecond() {
        return this.t2;
    }

    /** Compares two strings numerically when both parse as {@code long}, else lexicographically. */
    public static int compareToken(String a, String b) {
        if (a.equals(b)) {
            return 0;
        }
        if (a.isEmpty()) {
            return -1;
        }
        if (b.isEmpty()) {
            return 1;
        }
        try {
            return Long.compare(Long.parseLong(a), Long.parseLong(b));
        } catch (NumberFormatException e) {
            return a.compareTo(b);
        }
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        this.t1 = in.readUTF();
        this.t2 = in.readUTF();
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeUTF(this.t1);
        out.writeUTF(this.t2);
    }

    @Override
    public int compareTo(TextPair tp) {
        int sortKey = compareToken(this.t1, tp.getFirst());
        if (sortKey == 0) {
            sortKey = compareToken(this.t2, tp.getSecond());
        }
        return sortKey;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof TextPair)) {
            return false;
        }
        TextPair other = (TextPair) o;
        return t1.equals(other.t1) && t2.equals(other.t2);
    }

    @Override
    public int hashCode() {
        return Objects.hash(t1, t2);
    }

    @Override
    public String toString() {
        if (this.t2.isEmpty()) {
            return this.t1;
        }
        return this.t1 + "," + this.t2;
    }
}
