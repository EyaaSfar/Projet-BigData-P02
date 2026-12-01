package com.bigdata.paysim.mr1;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparable;

public class AccountStepKey implements WritableComparable<AccountStepKey> {
    private final Text account = new Text();
    private int step;

    public AccountStepKey() {}

    public void set(String acc, int s) {
        account.set(acc);
        step = s;
    }

    public String getAccount() { return account.toString(); }
    public int getStep() { return step; }

    @Override
    public void write(DataOutput out) throws IOException {
        account.write(out);
        out.writeInt(step);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        account.readFields(in);
        step = in.readInt();
    }

    @Override
    public int compareTo(AccountStepKey o) {
        int c = account.compareTo(o.account);
        return c != 0 ? c : Integer.compare(step, o.step);
    }

    // Partition par compte : toutes les heures d'un compte vont au même reducer.
    @Override
    public int hashCode() {
        return account.hashCode() & Integer.MAX_VALUE;
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof AccountStepKey)) return false;
        AccountStepKey k = (AccountStepKey) o;
        return account.equals(k.account) && step == k.step;
    }

    @Override
    public String toString() {
        return account + "\t" + step;
    }
}