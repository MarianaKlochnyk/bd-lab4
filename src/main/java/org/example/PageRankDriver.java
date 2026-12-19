package org.example;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

public class PageRankDriver {
    private static final int MAX_ITERATIONS = 20;
    private static final double DAMPING_FACTOR = 0.85;
    private static final int NUMBER_OF_PAGES = 10332;

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();

        String hadoopConf = System.getenv("HADOOP_CONF_DIR");

        if (hadoopConf != null) {
            conf.addResource(new Path(hadoopConf + "/core-site.xml"));
            conf.addResource(new Path(hadoopConf + "/hdfs-site.xml"));
        }

        FileSystem fs = FileSystem.get(conf);

        Path inputPath = new Path("/pagerank/input/pagerank_input.txt");

        if (!fs.exists(inputPath)) {
            throw new IOException("Input file not found in HDFS: " + inputPath);
        }

        Path currentInput = inputPath;

        for (int iteration = 1; iteration <= MAX_ITERATIONS; iteration++) {
            System.out.println("PageRank iteration: " + iteration);

            double danglingMass = calculateDanglingMass(
                    fs,
                    currentInput
            );

            System.out.println("Dangling mass: " + danglingMass);

            Configuration iterationConf = new Configuration(conf);

            iterationConf.setDouble(
                    "pagerank.damping",
                    DAMPING_FACTOR
            );

            iterationConf.setDouble(
                    "pagerank.danglingMass",
                    danglingMass
            );

            iterationConf.setInt(
                    "pagerank.numberOfPages",
                    NUMBER_OF_PAGES
            );

            Path iterationOutput = new Path(
                    "/pagerank/iteration-" + iteration
            );

            if (fs.exists(iterationOutput)) {
                fs.delete(iterationOutput, true);
            }

            Job pageRankJob = Job.getInstance(
                    iterationConf,
                    "PageRank Calculation " + iteration
            );

            pageRankJob.setJarByClass(PageRankDriver.class);

            pageRankJob.setMapperClass(PageRankMapper.class);
            pageRankJob.setReducerClass(PageRankReducer.class);

            pageRankJob.setMapOutputKeyClass(Text.class);
            pageRankJob.setMapOutputValueClass(Text.class);

            pageRankJob.setOutputKeyClass(Text.class);
            pageRankJob.setOutputValueClass(Text.class);

            pageRankJob.setInputFormatClass(TextInputFormat.class);
            pageRankJob.setOutputFormatClass(TextOutputFormat.class);

            FileInputFormat.addInputPath(
                    pageRankJob,
                    currentInput
            );

            FileOutputFormat.setOutputPath(
                    pageRankJob,
                    iterationOutput
            );

            if (!pageRankJob.waitForCompletion(true)) {
                throw new IOException("PageRank job failed at iteration " + iteration);
            }

            currentInput = iterationOutput;
        }

        System.out.println("PageRank calculation completed!");
        System.out.println("Final results: " + currentInput);

        fs.close();
    }

    private static double calculateDanglingMass(FileSystem fs, Path inputPath) throws IOException {
        double danglingMass = 0.0;

        FileStatus status = fs.getFileStatus(inputPath);

        if (status.isFile()) {
            danglingMass += processFile(fs, inputPath);
        } else {
            FileStatus[] files = fs.listStatus(inputPath);

            for (FileStatus file : files) {
                if (file.isFile()
                        && file.getPath().getName().startsWith("part-")) {

                    danglingMass += processFile(
                            fs,
                            file.getPath()
                    );
                }
            }
        }

        return danglingMass;
    }

    private static double processFile(FileSystem fs, Path filePath) throws IOException {
        double danglingMass = 0.0;

        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(fs.open(filePath)))) {

            String line;

            while ((line = reader.readLine()) != null) {

                String[] parts = line.split("\t", -1);

                if (parts.length != 3) {
                    continue;
                }

                double rank = Double.parseDouble(parts[1]);
                String adjacencyList = parts[2];

                if (adjacencyList.isEmpty()) {
                    danglingMass += rank;
                }
            }
        }

        return danglingMass;
    }
}
