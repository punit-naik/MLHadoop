package com.lineindexer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import com.lineindexer.util.OffsetFileBuilder;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class LineIndexerTest {

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    private Configuration localConf() {
        Configuration conf = new Configuration();
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");
        return conf;
    }

    private Map<Long, String> readOutputMap(File outputDir) throws IOException {
        Map<Long, String> rows = new TreeMap<>();
        File[] files = outputDir.listFiles((dir, name) -> name.startsWith("part-"));
        assertTrue("Expected at least one part-* output file", files != null && files.length > 0);
        for (File file : files) {
            for (String line : Files.readAllLines(file.toPath(), StandardCharsets.UTF_8)) {
                if (line.isEmpty()) {
                    continue;
                }
                String[] parts = line.split("\t", 2);
                long idx = Long.parseLong(parts[0]);
                if (rows.put(idx, parts[1]) != null) {
                    fail("Duplicate global index: " + idx);
                }
            }
        }
        return rows;
    }

    @Test
    public void indexesNonDataTxtFilenameWithUnderscores() throws Exception {
        File inputDir = tmp.newFolder("input_custom");
        File inputFile = new File(inputDir, "my_records_v2.txt");
        List<String> lines = List.of("alpha", "beta", "gamma", "delta");
        Files.write(inputFile.toPath(), lines, StandardCharsets.UTF_8);

        Path tempDir = new Path(tmp.newFolder("temp_custom").toURI());
        Path outputDir = new Path(new File(tmp.getRoot(), "out_custom").toURI());

        assertTrue(LineIndexerDriver.run(localConf(), new Path(inputFile.toURI()), tempDir, outputDir, true));
        assertTrue("Expected tempDir to be cleaned up by default", !new File(tempDir.toUri()).exists());

        List<String> out = Files.readAllLines(new File(new File(tmp.getRoot(), "out_custom"), "part-r-00000").toPath(),
                StandardCharsets.UTF_8);
        assertEquals(List.of("0\talpha", "1\tbeta", "2\tgamma", "3\tdelta"), out);
    }

    @Test
    public void indexesMultipleFilesWithoutSplitOffsetCollision() throws Exception {
        File inputDir = tmp.newFolder("input_multi");
        Files.write(new File(inputDir, "a_file.txt").toPath(), List.of("a0", "a1", "a2"), StandardCharsets.UTF_8);
        Files.write(new File(inputDir, "b_file.txt").toPath(), List.of("b0", "b1"), StandardCharsets.UTF_8);
        Files.write(new File(inputDir, "c_file.txt").toPath(), List.of("c0", "c1", "c2", "c3"), StandardCharsets.UTF_8);

        Path tempDir = new Path(tmp.newFolder("temp_multi").toURI());
        File outputFile = new File(tmp.getRoot(), "out_multi");

        assertTrue(LineIndexerDriver.run(localConf(), new Path(inputDir.toURI()), tempDir, new Path(outputFile.toURI()), true));

        Map<Long, String> result = readOutputMap(outputFile);
        assertEquals(9, result.size());
        assertEquals("a0", result.get(0L));
        assertEquals("a2", result.get(2L));
        assertEquals("b0", result.get(3L));
        assertEquals("b1", result.get(4L));
        assertEquals("c0", result.get(5L));
        assertEquals("c3", result.get(8L));
    }

    @Test
    public void indexesSingleFileAcrossMultipleSplits() throws Exception {
        File inputDir = tmp.newFolder("input_splits");
        File inputFile = new File(inputDir, "split_test.txt");
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            expected.add("line-content-" + i);
        }
        Files.write(inputFile.toPath(), expected, StandardCharsets.UTF_8);

        Configuration conf = localConf();
        conf.setLong("mapreduce.input.fileinputformat.split.maxsize", 40L);

        Path tempDir = new Path(tmp.newFolder("temp_splits").toURI());
        File outputFile = new File(tmp.getRoot(), "out_splits");

        assertTrue(LineIndexerDriver.run(conf, new Path(inputFile.toURI()), tempDir, new Path(outputFile.toURI()), true));

        Map<Long, String> result = readOutputMap(outputFile);
        assertEquals(expected.size(), result.size());
        for (int i = 0; i < expected.size(); i++) {
            assertEquals(expected.get(i), result.get((long) i));
        }
    }

    @Test
    public void supportsUnsortedMapOnlyOutput() throws Exception {
        File inputDir = tmp.newFolder("input_unsorted");
        File inputFile = new File(inputDir, "items.txt");
        Files.write(inputFile.toPath(), List.of("x", "y", "z"), StandardCharsets.UTF_8);

        Path tempDir = new Path(tmp.newFolder("temp_unsorted").toURI());
        File outputFile = new File(tmp.getRoot(), "out_unsorted");

        assertTrue(LineIndexerDriver.run(localConf(), new Path(inputFile.toURI()), tempDir, new Path(outputFile.toURI()), false));

        Map<Long, String> result = readOutputMap(outputFile);
        assertEquals(Map.of(0L, "x", 1L, "y", 2L, "z"), result);
    }

    @Test
    public void offsetFileBuilderSortsOffsetsNumericallyAndPreservesNames() throws Exception {
        File job1Dir = tmp.newFolder("job1_counts");
        Files.write(new File(job1Dir, "part-m-00000").toPath(), List.of(
                "logs_2026.txt_100\t4",
                "logs_2026.txt_0\t5",
                "logs_2026.txt_20\t3",
                "alpha.txt_0\t2"
        ), StandardCharsets.UTF_8);

        File offsetFile = new File(tmp.getRoot(), "split_offsets.txt");
        OffsetFileBuilder.buildOffsetFile(localConf(), new Path(job1Dir.toURI()), new Path(offsetFile.toURI()));

        List<String> lines = Files.readAllLines(offsetFile.toPath(), StandardCharsets.UTF_8);
        assertEquals(List.of(
                "alpha.txt_0\t0",
                "logs_2026.txt_0\t2",
                "logs_2026.txt_20\t7",
                "logs_2026.txt_100\t10"
        ), lines);
    }

    @Test
    public void indexesMultipleSmallFilesWithCombineTextInputFormat() throws Exception {
        File inputDir = tmp.newFolder("input_combine");
        Files.write(new File(inputDir, "f1.txt").toPath(), List.of("r0", "r1"), StandardCharsets.UTF_8);
        Files.write(new File(inputDir, "f2.txt").toPath(), List.of("r2", "r3", "r4"), StandardCharsets.UTF_8);
        Files.write(new File(inputDir, "f3.txt").toPath(), List.of("r5"), StandardCharsets.UTF_8);

        Configuration conf = localConf();
        conf.setBoolean(OffsetFileBuilder.COMBINE_SPLITS_KEY, true);

        Path tempDir = new Path(tmp.newFolder("temp_combine").toURI());
        File outputFile = new File(tmp.getRoot(), "out_combine");

        assertTrue(LineIndexerDriver.run(conf, new Path(inputDir.toURI()), tempDir, new Path(outputFile.toURI()), true));

        Map<Long, String> result = readOutputMap(outputFile);
        assertEquals(6, result.size());
        for (long i = 0; i < 6; i++) {
            assertTrue("Missing index " + i, result.containsKey(i));
        }
    }

    @Test(expected = IOException.class)
    public void offsetFileBuilderRejectsMalformedLine() throws Exception {
        File job1Dir = tmp.newFolder("job1_bad");
        Files.write(new File(job1Dir, "part-m-00000").toPath(), List.of("bad_line_without_tab"), StandardCharsets.UTF_8);
        OffsetFileBuilder.buildOffsetFile(localConf(), new Path(job1Dir.toURI()),
                new Path(new File(tmp.getRoot(), "bad_offsets.txt").toURI()));
    }
}
