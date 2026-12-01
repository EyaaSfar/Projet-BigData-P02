package com.bigdata.paysim.mr2;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparable;

/** Clé totale (compte, step). Le partitionnement par compte est fait à part. */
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

    public int compareAccount(AccountStepKey o) {
        return account.compareTo(o.account);
    }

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
        int c = compareAccount(o);
        return c != 0 ? c : Integer.compare(step, o.step);
    }

    @Override
    public int hashCode() {
        int h = account.hashCode();
        h = 31 * h + step;
        return h;
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof AccountStepKey)) return false;
        AccountStepKey k = (AccountStepKey) o;
        return step == k.step && account.equals(k.account);
    }
}
