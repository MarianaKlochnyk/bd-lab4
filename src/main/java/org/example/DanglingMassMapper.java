package org.example;
import java.io.IOException;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.mapreduce.Mapper;

public class DanglingMassMapper extends Mapper<LongWritable, Text, Text, DoubleWritable> {
    private final Text outputKey = new Text("dangling");
    private final DoubleWritable outputValue = new DoubleWritable();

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

        double rank = Double.parseDouble(parts[1]);
        String adjacencyList = parts[2];

        if (adjacencyList.isEmpty()) {
            outputValue.set(rank);
            context.write(outputKey, outputValue);
        }
    }
}