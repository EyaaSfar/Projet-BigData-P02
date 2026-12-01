package com.bigdata.paysim.mr2;

/** Lecture d'une ligne TSV produite par MR1. */
public final class Mr1ProfileLine {

    public final String account;
    public final HourProfile profile;

    private Mr1ProfileLine(String account, HourProfile profile) {
        this.account = account;
        this.profile = profile;
    }

    public enum Reject {
        OK, EMPTY, HEADER, BAD_FIELDS, BAD_STEP, BAD_COUNT, BAD_AMOUNT, BAD_ACCOUNT
    }

    public static final class Parsed {
        public final Reject reject;
        public final Mr1ProfileLine line;

        private Parsed(Reject reject, Mr1ProfileLine line) {
            this.reject = reject;
            this.line = line;
        }
    }

    /**
     * Colonnes MR1 : compte, step, count, somme, moyenne, maximum,
     * CASH_IN, CASH_OUT, DEBIT, PAYMENT, TRANSFER.
     * La moyenne est ignorée : elle se recalcule par somme / effectif.
     */
    public static Parsed parse(String raw) {
        if (raw == null) return new Parsed(Reject.EMPTY, null);
        String line = raw.trim();
        if (line.isEmpty()) return new Parsed(Reject.EMPTY, null);
        if (line.startsWith("account") || line.startsWith("nameOrig") || line.startsWith("step")) {
            return new Parsed(Reject.HEADER, null);
        }
        String[] f = line.split("\t", -1);
        if (f.length < 11) return new Parsed(Reject.BAD_FIELDS, null);

        String account = f[0].trim();
        if (account.isEmpty()) return new Parsed(Reject.BAD_ACCOUNT, null);

        int step;
        long count;
        double sum;
        double max;
        long cashOut;
        long transfer;
        try {
            step = Integer.parseInt(f[1].trim());
        } catch (NumberFormatException e) {
            return new Parsed(Reject.BAD_STEP, null);
        }
        try {
            count = Long.parseLong(f[2].trim());
            sum = Double.parseDouble(f[3].trim());
            max = Double.parseDouble(f[5].trim());
            cashOut = Long.parseLong(f[7].trim());
            transfer = Long.parseLong(f[10].trim());
        } catch (NumberFormatException e) {
            return new Parsed(Reject.BAD_AMOUNT, null);
        }
        if (count <= 0) return new Parsed(Reject.BAD_COUNT, null);
        if (Double.isNaN(sum) || Double.isInfinite(sum) || sum < 0
                || Double.isNaN(max) || max < 0 || cashOut < 0 || transfer < 0) {
            return new Parsed(Reject.BAD_AMOUNT, null);
        }
        return new Parsed(Reject.OK, new Mr1ProfileLine(account,
                new HourProfile(step, count, sum, max, cashOut, transfer)));
    }
}
