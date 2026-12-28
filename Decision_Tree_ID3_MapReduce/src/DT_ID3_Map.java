import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/**
 * Emits all non-empty training rows to a single reducer so the ID3 tree is built
 * globally across all input splits rather than independently per split.
 */
public class DT_ID3_Map extends Mapper<LongWritable, Text, Text, Text> {

    private static final Text TREE_KEY = new Text("TREE");

    @Override
    public void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
        String line = value.toString().trim();
        if (!line.isEmpty()) {
            context.write(TREE_KEY, new Text(line));
        }
    }
}
