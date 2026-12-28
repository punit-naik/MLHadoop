import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/**
 * Aggregates local counts per key within a split and emits every key's partial sum
 * so global top-{@code N} selection in {@link Top_N_Reducer} never drops keys whose
 * combined cross-split total ranks in the top {@code N}.
 */
public class Top_N_Mapper extends Mapper<LongWritable, Text, Text, IntWritable> {

    private Map<String, Integer> localCounts;

    @Override
    public void setup(Context context) {
        this.localCounts = new HashMap<>();
    }

    @Override
    public void map(LongWritable key, Text value, Context context) {
        String line = value.toString().trim();
        if (line.isEmpty()) {
            return;
        }
        int sep = line.lastIndexOf(',');
        if (sep <= 0 || sep == line.length() - 1) {
            return;
        }
        String item = line.substring(0, sep).trim();
        int count = Integer.parseInt(line.substring(sep + 1).trim());
        this.localCounts.merge(item, count, Integer::sum);
    }

    @Override
    public void cleanup(Context context) throws IOException, InterruptedException {
        for (Map.Entry<String, Integer> entry : this.localCounts.entrySet()) {
            context.write(new Text(entry.getKey()), new IntWritable(entry.getValue()));
        }
    }
}
