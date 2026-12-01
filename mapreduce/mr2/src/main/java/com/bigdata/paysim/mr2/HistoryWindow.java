package com.bigdata.paysim.mr2;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Fenêtres strictement antérieures au pas évalué.
 * Une heure sans profil compte pour zéro opération. Elle n'est pas inventée.
 * La moyenne et le taux restent NA quand le dénominateur est nul.
 */
public final class HistoryWindow {

    public static final int WINDOW = 24;
    public static final String NO_HISTORY = "NO_HISTORY";
    public static final String INCOMPLETE = "INCOMPLETE";
    public static final String EMPTY_WINDOW = "EMPTY_WINDOW";
    public static final String OK = "OK";

    private HistoryWindow() {}

    public static List<FeatureRow> compute(List<HourProfile> input) {
        List<HourProfile> hours = mergeAndSort(input);
        List<FeatureRow> rows = new ArrayList<>();
        if (hours.isEmpty()) return rows;

        int firstStep = hours.get(0).step;
        int left = 0;
        long countPast = 0;
        double sumPast = 0;
        long count24 = 0;
        double sum24 = 0;
        long cashOut24 = 0;
        long transfer24 = 0;

        for (int i = 0; i < hours.size(); i++) {
            HourProfile h = hours.get(i);
            int s = h.step;
            while (left < i && hours.get(left).step < s - WINDOW) {
                HourProfile old = hours.get(left);
                count24 -= old.count;
                sum24 -= old.sum;
                cashOut24 -= old.cashOut;
                transfer24 -= old.transfer;
                left++;
            }
            rows.add(row(s, false, firstStep, countPast, sumPast, count24, sum24, cashOut24, transfer24));
            countPast += h.count;
            sumPast += h.sum;
            count24 += h.count;
            sum24 += h.sum;
            cashOut24 += h.cashOut;
            transfer24 += h.transfer;
        }

        int snapshotStep = hours.get(hours.size() - 1).step + 1;
        while (left < hours.size() && hours.get(left).step < snapshotStep - WINDOW) {
            HourProfile old = hours.get(left);
            count24 -= old.count;
            sum24 -= old.sum;
            cashOut24 -= old.cashOut;
            transfer24 -= old.transfer;
            left++;
        }
        rows.add(row(snapshotStep, true, firstStep, countPast, sumPast, count24, sum24, cashOut24, transfer24));
        return rows;
    }

    private static FeatureRow row(int step, boolean snapshot, int firstStep,
                                  long countPast, double sumPast,
                                  long count24, double sum24, long cashOut24, long transfer24) {
        String status;
        if (countPast == 0) status = NO_HISTORY;
        else if (firstStep > step - WINDOW) status = INCOMPLETE;
        else if (count24 == 0) status = EMPTY_WINDOW;
        else status = OK;

        double meanPast = countPast == 0 ? Double.NaN : sumPast / countPast;
        double mean24 = count24 == 0 ? Double.NaN : sum24 / count24;
        double rate = count24 == 0 ? Double.NaN : (cashOut24 + transfer24) / (double) count24;
        return new FeatureRow(step, snapshot, status, countPast, sumPast, meanPast,
                count24, sum24, mean24, rate, cashOut24, transfer24);
    }

    static List<HourProfile> mergeAndSort(List<HourProfile> input) {
        Map<Integer, HourProfile> byStep = new LinkedHashMap<>();
        for (HourProfile h : input) {
            if (h.count <= 0) continue;
            HourProfile prev = byStep.get(h.step);
            if (prev == null) {
                byStep.put(h.step, h);
            } else {
                byStep.put(h.step, new HourProfile(
                        h.step,
                        prev.count + h.count,
                        prev.sum + h.sum,
                        Math.max(prev.max, h.max),
                        prev.cashOut + h.cashOut,
                        prev.transfer + h.transfer));
            }
        }
        List<HourProfile> hours = new ArrayList<>(byStep.values());
        hours.sort(Comparator.comparingInt(h -> h.step));
        return hours;
    }

    public static String format(String account, FeatureRow r) {
        return account + "\t" + r.step + "\t"
                + (r.snapshot ? "SNAPSHOT" : "FEATURE") + "\t"
                + r.windowStatus + "\t"
                + r.countPast + "\t"
                + num(r.sumPast) + "\t"
                + num(r.meanPast) + "\t"
                + r.count24 + "\t"
                + num(r.sum24) + "\t"
                + num(r.mean24) + "\t"
                + num(r.tcRate24) + "\t"
                + r.cashOut24 + "\t"
                + r.transfer24;
    }

    public static String num(double v) {
        if (Double.isNaN(v)) return "NA";
        return String.format(Locale.US, "%.6f", v);
    }
}
