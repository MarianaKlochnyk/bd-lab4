package org.example;
import java.io.IOException;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class PageRankMapper extends Mapper<LongWritable, Text, Text, Text> {
    private final Text outputKey = new Text();
    private final Text outputValue = new Text();

    @Override
    protected void map(
            LongWritable key,
            Text value,
            Context context
    ) throws IOException, InterruptedException {

        String[] parts = value.toString().split("\t", -1);

        if (parts.length != 3) {
            return;
        }

        String page = parts[0];
        double rank = Double.parseDouble(parts[1]);
        String adjacencyList = parts[2];

        outputKey.set(page);
        outputValue.set("!adj:" + adjacencyList);

        context.write(outputKey, outputValue);

        if (adjacencyList.isEmpty()) {
            return;
        }

        String[] neighbors = adjacencyList.split(",");

        double contribution = rank / neighbors.length;

        for (String neighbor : neighbors) {
            outputKey.set(neighbor);
            outputValue.set(String.valueOf(contribution));
            context.write(outputKey, outputValue);
        }
    }
}