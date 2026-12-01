package com.bigdata.paysim.mr1;

import java.io.IOException;
import org.apache.hadoop.mapreduce.Reducer;

public class AccountProfileCombiner
        extends Reducer<AccountStepKey, ProfileWritable, AccountStepKey, ProfileWritable> {

    private final ProfileWritable acc = new ProfileWritable();

    @Override
    protected void reduce(AccountStepKey key, Iterable<ProfileWritable> values, Context context)
            throws IOException, InterruptedException {
        acc.clear();
        for (ProfileWritable v : values) acc.merge(v);
        context.write(key, acc);
    }
}