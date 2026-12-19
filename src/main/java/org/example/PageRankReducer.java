package org.example;
import java.io.IOException;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

public class PageRankReducer extends Reducer<Text, Text, Text, Text> {
    private double dampingFactor;
    private double danglingMass;
    private int numberOfPages;

    @Override
    protected void setup(Context context) {
        dampingFactor = context.getConfiguration()
                .getDouble("pagerank.damping", 0.85);

        danglingMass = context.getConfiguration()
                .getDouble("pagerank.danglingMass", 0.0);

        numberOfPages = context.getConfiguration()
                .getInt("pagerank.numberOfPages", 1);
    }

    @Override
    protected void reduce(
            Text key,
            Iterable<Text> values,
            Context context
    ) throws IOException, InterruptedException {
        double incomingRank = 0.0;
        String adjacencyList = "";

        for (Text value : values) {
            String currentValue = value.toString();

            if (currentValue.startsWith("!adj:")) {
                adjacencyList = currentValue.substring(5);
            } else {
                incomingRank += Double.parseDouble(currentValue);
            }
        }

        double newRank = (1.0 - dampingFactor) / numberOfPages
                + dampingFactor * (
                incomingRank
                        + danglingMass / numberOfPages
        );

        String outputValue = newRank + "\t" + adjacencyList;

        context.write(key, new Text(outputValue));
    }
}