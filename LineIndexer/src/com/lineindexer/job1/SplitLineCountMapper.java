package com.lineindexer.job1;

import java.io.IOException;

import com.lineindexer.util.OffsetFileBuilder;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;

/**
 * Counts the number of input lines assigned to a single {@link FileSplit}
 * and emits {@code <fileName_splitStart, lineCount>} once in {@link #cleanup(Context)}.
 */
public class SplitLineCountMapper
        extends Mapper<LongWritable, Text, Text, LongWritable> {

    private long lineCount = 0;
    private String splitId;
    private final Text outKey = new Text();
    private final LongWritable outVal = new LongWritable();

    @Override
    protected void setup(Context context) {
        FileSplit split = (FileSplit) context.getInputSplit();
        this.splitId = OffsetFileBuilder.formatSplitId(split.getPath().getName(), split.getStart());
        this.lineCount = 0;
    }

    @Override
    protected void map(LongWritable key, Text value, Context context) {
        this.lineCount++;
    }

    @Override
    protected void cleanup(Context context)
            throws IOException, InterruptedException {
        this.outKey.set(this.splitId);
        this.outVal.set(this.lineCount);
        context.write(this.outKey, this.outVal);
    }
}
