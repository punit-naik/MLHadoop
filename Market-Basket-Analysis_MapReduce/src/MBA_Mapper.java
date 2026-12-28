import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/**
 * Generates all unique {@code group_num}-item combinations {@code C(n, group_num)}
 * in sorted canonical order for each transaction line.
 */
public class MBA_Mapper extends Mapper<LongWritable, Text, Text, IntWritable> {

    private static final IntWritable ONE = new IntWritable(1);
    private int groupNum = 2;

    @Override
    public void setup(Context context) {
        this.groupNum = context.getConfiguration().getInt("group_num", 2);
    }

    @Override
    public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        String line = value.toString().trim();
        if (line.isEmpty()) {
            return;
        }
        TreeSet<String> uniqueSorted = new TreeSet<>();
        for (String item : line.split(",")) {
            String trimmed = item.trim();
            if (!trimmed.isEmpty()) {
                uniqueSorted.add(trimmed);
            }
        }
        if (uniqueSorted.size() < this.groupNum || this.groupNum <= 0) {
            return;
        }
        List<String> items = new ArrayList<>(uniqueSorted);
        emitCombinations(items, 0, this.groupNum, new ArrayList<>(this.groupNum), context);
    }

    private static void emitCombinations(List<String> items,
                                         int start,
                                         int remaining,
                                         List<String> current,
                                         Context context) throws IOException, InterruptedException {
        if (remaining == 0) {
            context.write(new Text(String.join(",", current)), ONE);
            return;
        }
        for (int i = start; i <= items.size() - remaining; i++) {
            current.add(items.get(i));
            emitCombinations(items, i + 1, remaining - 1, current, context);
            current.remove(current.size() - 1);
        }
    }
}
