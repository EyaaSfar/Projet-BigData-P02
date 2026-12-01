package com.bigdata.paysim.mr1;

import java.io.IOException;
import java.util.Locale;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

public class AccountProfileReducer
        extends Reducer<AccountStepKey, ProfileWritable, AccountStepKey, Text> {

    public enum Output { PROFILES_WRITTEN }

    private final ProfileWritable acc = new ProfileWritable();
    private final Text out = new Text();

    @Override
    protected void reduce(AccountStepKey key, Iterable<ProfileWritable> values, Context context)
            throws IOException, InterruptedException {
        acc.clear();
        for (ProfileWritable v : values) acc.merge(v);

        double mean = acc.getSum() / acc.getCount();
        long[] t = acc.getTypes();
        // nbTransactions, somme, moyenne, maximum, puis histogramme CASH_IN, CASH_OUT, DEBIT, PAYMENT, TRANSFER
        out.set(String.format(Locale.US, "%d\t%.2f\t%.2f\t%.2f\t%d\t%d\t%d\t%d\t%d",
                acc.getCount(), acc.getSum(), mean, acc.getMax(), t[0], t[1], t[2], t[3], t[4]));
        context.write(key, out);
        context.getCounter(Output.PROFILES_WRITTEN).increment(1);
    }
}