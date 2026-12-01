package com.bigdata.paysim.mr1;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;

/**
 * MR1 Reducer — Profils Compte/Heure
 *
 * Input  : clé = "nameOrig\ttype\thour", valeurs = ["amount\tisFraud", ...]
 * Output : clé = "nameOrig\ttype\thour", valeur = "count\ttotalAmount\tavgAmount\tfraudCount\tfraudRate"
 *
 * Format de sortie TSV :
 *   nameOrig  type  hour  count  totalAmount  avgAmount  fraudCount  fraudRate
 */
public class AccountProfileReducer extends Reducer<Text, Text, Text, Text> {

    private final Text outValue = new Text();

    @Override
    protected void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {

        long   count       = 0;
        double totalAmount = 0.0;
        long   fraudCount  = 0;

        for (Text val : values) {
            String[] parts = val.toString().split("\t");
            if (parts.length < 2) continue;

            try {
                double amount  = Double.parseDouble(parts[0]);
                int    isFraud = Integer.parseInt(parts[1]);
                count++;
                totalAmount += amount;
                fraudCount  += isFraud;
            } catch (NumberFormatException e) {
                context.getCounter("PaySim", "ReducerParseError").increment(1);
            }
        }

        if (count == 0) return;

        double avgAmount  = totalAmount / count;
        double fraudRate  = (double) fraudCount / count;

        outValue.set(String.format("%d\t%.2f\t%.2f\t%d\t%.6f",
                count, totalAmount, avgAmount, fraudCount, fraudRate));

        context.write(key, outValue);
    }
}
