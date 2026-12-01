package com.bigdata.paysim.mr1;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import org.apache.hadoop.io.Writable;

public class ProfileWritable implements Writable {
    public static final String[] TYPES = {"CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"};

    private long count;
    private double sum;
    private double max;
    private final long[] types = new long[TYPES.length];

    public void setSingle(double amount, int typeIdx) {
        clear();
        count = 1;
        sum = amount;
        max = amount;
        types[typeIdx] = 1;
    }

    public void clear() {
        count = 0;
        sum = 0;
        max = 0;
        for (int i = 0; i < types.length; i++) types[i] = 0;
    }

    // Fusion associative : somme + effectif + maximum (jamais de moyenne de moyennes).
    public void merge(ProfileWritable o) {
        count += o.count;
        sum += o.sum;
        if (o.max > max) max = o.max;
        for (int i = 0; i < types.length; i++) types[i] += o.types[i];
    }

    public long getCount() { return count; }
    public double getSum() { return sum; }
    public double getMax() { return max; }
    public long[] getTypes() { return types; }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeLong(count);
        out.writeDouble(sum);
        out.writeDouble(max);
        for (long t : types) out.writeLong(t);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        count = in.readLong();
        sum = in.readDouble();
        max = in.readDouble();
        for (int i = 0; i < types.length; i++) types[i] = in.readLong();
    }
}