package lu_decomposition.naive_gausssian.io;

import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.io.WritableComparator;

public class TextPairComparator extends WritableComparator {
    protected TextPairComparator() {
        super(TextPair.class, true);
    }

    @SuppressWarnings("rawtypes")
    @Override
    public int compare(WritableComparable w1, WritableComparable w2) {
        return ((TextPair) w1).compareTo((TextPair) w2);
    }
}
