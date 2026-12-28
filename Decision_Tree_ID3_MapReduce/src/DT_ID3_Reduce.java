import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/** Builds the global ID3 decision tree from all training rows and outputs rule lines. */
public class DT_ID3_Reduce extends Reducer<Text, Text, Text, Text> {

    @Override
    public void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {
        List<String> rows = new ArrayList<>();
        for (Text value : values) {
            rows.add(value.toString());
        }
        LinkedHashMap<String, String> rules = BuildTree.build(rows);
        for (Map.Entry<String, String> entry : rules.entrySet()) {
            context.write(new Text(entry.getKey()), new Text(entry.getValue()));
        }
    }
}
