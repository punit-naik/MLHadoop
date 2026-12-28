import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/**
 * Job 1 mapper: forwards all {@code userId,itemId,rating} records to the single reducer
 * so co-occurrence and score matrices are computed globally across all splits without
 * racing on shared HDFS files.
 */
public class RecMap extends Mapper<LongWritable, Text, Text, Text> {

    private static final Text ALL_KEY = new Text("ALL");

    @Override
    public void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
        String line = value.toString().trim();
        if (!line.isEmpty()) {
            context.write(ALL_KEY, new Text(line));
        }
    }
}
