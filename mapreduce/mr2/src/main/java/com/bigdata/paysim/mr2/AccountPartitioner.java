package com.bigdata.paysim.mr2;

import org.apache.hadoop.mapreduce.Partitioner;

/** Toutes les heures d'un même compte arrivent dans le même reducer. */
public class AccountPartitioner extends Partitioner<AccountStepKey, HourProfileWritable> {

    @Override
    public int getPartition(AccountStepKey key, HourProfileWritable value, int numPartitions) {
        int h = key.getAccount().hashCode() & Integer.MAX_VALUE;
        return h % numPartitions;
    }
}
