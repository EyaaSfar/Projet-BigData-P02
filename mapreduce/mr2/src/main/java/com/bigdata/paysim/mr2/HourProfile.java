package com.bigdata.paysim.mr2;

/** Agrégat MR1 d'un compte sur un step. */
public final class HourProfile {
    public final int step;
    public final long count;
    public final double sum;
    public final double max;
    public final long cashOut;
    public final long transfer;

    public HourProfile(int step, long count, double sum, double max, long cashOut, long transfer) {
        this.step = step;
        this.count = count;
        this.sum = sum;
        this.max = max;
        this.cashOut = cashOut;
        this.transfer = transfer;
    }
}
