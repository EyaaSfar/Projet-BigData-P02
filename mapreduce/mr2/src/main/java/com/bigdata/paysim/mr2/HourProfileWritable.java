package com.bigdata.paysim.mr2;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import org.apache.hadoop.io.Writable;

/** Profil horaire MR1 transporté vers le reducer. Le step est dans la valeur : la clé du reduce n'est que la première du groupe. */
public class HourProfileWritable implements Writable {

    private int step;
    private long count;
    private double sum;
    private double max;
    private long cashOut;
    private long transfer;

    public void set(int step, long count, double sum, double max, long cashOut, long transfer) {
        this.step = step;
        this.count = count;
        this.sum = sum;
        this.max = max;
        this.cashOut = cashOut;
        this.transfer = transfer;
    }

    public HourProfile toProfile() {
        return new HourProfile(step, count, sum, max, cashOut, transfer);
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeInt(step);
        out.writeLong(count);
        out.writeDouble(sum);
        out.writeDouble(max);
        out.writeLong(cashOut);
        out.writeLong(transfer);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        step = in.readInt();
        count = in.readLong();
        sum = in.readDouble();
        max = in.readDouble();
        cashOut = in.readLong();
        transfer = in.readLong();
    }
}
