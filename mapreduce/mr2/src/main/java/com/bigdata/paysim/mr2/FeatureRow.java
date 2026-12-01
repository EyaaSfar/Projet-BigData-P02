package com.bigdata.paysim.mr2;

/** Indicateurs disponibles strictement avant {@code step}. NaN = valeur manquante signalée. */
public final class FeatureRow {
    public final int step;
    public final boolean snapshot;
    public final String windowStatus;
    public final long countPast;
    public final double sumPast;
    public final double meanPast;
    public final long count24;
    public final double sum24;
    public final double mean24;
    public final double tcRate24;
    public final long cashOut24;
    public final long transfer24;

    public FeatureRow(int step, boolean snapshot, String windowStatus,
                      long countPast, double sumPast, double meanPast,
                      long count24, double sum24, double mean24, double tcRate24,
                      long cashOut24, long transfer24) {
        this.step = step;
        this.snapshot = snapshot;
        this.windowStatus = windowStatus;
        this.countPast = countPast;
        this.sumPast = sumPast;
        this.meanPast = meanPast;
        this.count24 = count24;
        this.sum24 = sum24;
        this.mean24 = mean24;
        this.tcRate24 = tcRate24;
        this.cashOut24 = cashOut24;
        this.transfer24 = transfer24;
    }

    public boolean sameNumbers(FeatureRow o) {
        return step == o.step
                && snapshot == o.snapshot
                && windowStatus.equals(o.windowStatus)
                && countPast == o.countPast
                && count24 == o.count24
                && cashOut24 == o.cashOut24
                && transfer24 == o.transfer24
                && close(sumPast, o.sumPast)
                && close(meanPast, o.meanPast)
                && close(sum24, o.sum24)
                && close(mean24, o.mean24)
                && close(tcRate24, o.tcRate24);
    }

    private static boolean close(double a, double b) {
        if (Double.isNaN(a) && Double.isNaN(b)) return true;
        return Double.compare(a, b) == 0 || Math.abs(a - b) < 1e-9;
    }
}
