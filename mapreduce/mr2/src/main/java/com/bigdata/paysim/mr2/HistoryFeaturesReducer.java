package com.bigdata.paysim.mr2;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Pour chaque pas s, les indicateurs n'utilisent que les pas strictement inférieurs à s.
 * Une ligne SNAPSHOT (step = dernier pas + 1) fige l'état utilisable par le rejeu.
 */
public class HistoryFeaturesReducer extends Reducer<AccountStepKey, HourProfileWritable, Text, Text> {

    public enum Out {
        FEATURE_ROWS, SNAPSHOT_ROWS, NO_HISTORY, INCOMPLETE, EMPTY_WINDOW, OK
    }

    private final Text outKey = new Text();
    private final Text outValue = new Text();

    @Override
    protected void reduce(AccountStepKey key, Iterable<HourProfileWritable> values, Context context)
            throws IOException, InterruptedException {
        String account = key.getAccount();
        List<HourProfile> hours = new ArrayList<>();
        for (HourProfileWritable v : values) {
            hours.add(v.toProfile());
        }
        for (FeatureRow row : HistoryWindow.compute(hours)) {
            String line = HistoryWindow.format(account, row);
            int tab = line.indexOf('\t');
            outKey.set(line.substring(0, tab));
            outValue.set(line.substring(tab + 1));
            context.write(outKey, outValue);
            if (row.snapshot) context.getCounter(Out.SNAPSHOT_ROWS).increment(1);
            else context.getCounter(Out.FEATURE_ROWS).increment(1);
            if (HistoryWindow.NO_HISTORY.equals(row.windowStatus)) {
                context.getCounter(Out.NO_HISTORY).increment(1);
            } else if (HistoryWindow.INCOMPLETE.equals(row.windowStatus)) {
                context.getCounter(Out.INCOMPLETE).increment(1);
            } else if (HistoryWindow.EMPTY_WINDOW.equals(row.windowStatus)) {
                context.getCounter(Out.EMPTY_WINDOW).increment(1);
            } else {
                context.getCounter(Out.OK).increment(1);
            }
        }
    }
}
