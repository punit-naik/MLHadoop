package lud.io;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Partitioner;

public class TextPairPartitioner extends Partitioner<TextPair, Text> {
    @Override
    public int getPartition(TextPair tp, Text value, int numPartitions) {
        return (tp.getFirst().hashCode() & Integer.MAX_VALUE) % numPartitions;
    }
}
