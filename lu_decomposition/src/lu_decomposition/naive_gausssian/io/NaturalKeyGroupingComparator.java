package lu_decomposition.naive_gausssian.io;

import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.io.WritableComparator;

public class NaturalKeyGroupingComparator extends WritableComparator {
    protected NaturalKeyGroupingComparator() {
        super(TextPair.class, true);
    }

    @SuppressWarnings("rawtypes")
    @Override
    public int compare(WritableComparable w1, WritableComparable w2) {
        TextPair tp1 = (TextPair) w1;
        TextPair tp2 = (TextPair) w2;
        return TextPair.compareToken(tp1.getFirst(), tp2.getFirst());
    }
}
