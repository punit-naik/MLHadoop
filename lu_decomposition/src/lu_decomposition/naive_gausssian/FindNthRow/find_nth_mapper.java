package lu_decomposition.naive_gausssian.FindNthRow;

import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import lu_decomposition.naive_gausssian.io.LongAndTextWritable;

public class find_nth_mapper extends Mapper<LongWritable, Text, NullWritable, LongAndTextWritable> {

    private LongWritable nthKey;
    private Text nthValue = null;

    @Override
    public void setup(Context context) {
        this.nthKey = new LongWritable(context.getConfiguration().getLong("n", 0));
        this.nthValue = null;
    }

    @Override
    public void map(LongWritable key, Text value, Context context) {
        String line = value.toString().trim();
        if (line.isEmpty()) {
            return;
        }
        String[] input = line.split("\\t", 2);
        if (input.length == 2 && !input[0].contains(",")) {
            LongWritable rowKey = new LongWritable(Long.parseLong(input[0].trim()));
            if (rowKey.compareTo(this.nthKey) == 0) {
                this.nthValue = new Text(input[1].trim());
            }
        }
    }

    @Override
    public void cleanup(Context context) throws IOException, InterruptedException {
        if (this.nthValue != null) {
            context.write(NullWritable.get(), new LongAndTextWritable(this.nthKey, this.nthValue));
        }
    }
}
