package com.bigdata.paysim.mr2;

import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.io.WritableComparator;

/** Un seul appel reduce par compte. L'ordre des valeurs reste celui du tri (step croissant). */
public class AccountGroupingComparator extends WritableComparator {

    protected AccountGroupingComparator() {
        super(AccountStepKey.class, true);
    }

    @Override
    public int compare(WritableComparable a, WritableComparable b) {
        return ((AccountStepKey) a).compareAccount((AccountStepKey) b);
    }
}
