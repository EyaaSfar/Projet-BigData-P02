package com.bigdata.paysim.mr1;

import java.io.IOException;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;

public class AccountProfileMapper extends Mapper<LongWritable, Text, AccountStepKey, ProfileWritable> {

    public enum Quality {
        LINES_READ, HEADER_SKIPPED, VALID,
        REJECTED_FIELDS, REJECTED_STEP, REJECTED_AMOUNT, REJECTED_ID, REJECTED_TYPE
    }

    private final AccountStepKey outKey = new AccountStepKey();
    private final ProfileWritable outValue = new ProfileWritable();
    private MultipleOutputs<AccountStepKey, ProfileWritable> mos;

    @Override
    protected void setup(Context context) {
        mos = new MultipleOutputs<>(context);
    }

    @Override
    protected void map(LongWritable offset, Text value, Context context)
            throws IOException, InterruptedException {
        String line = value.toString().trim();
        if (line.isEmpty()) return;
        context.getCounter(Quality.LINES_READ).increment(1);

        if (line.startsWith("step")) {
            context.getCounter(Quality.HEADER_SKIPPED).increment(1);
            return;
        }

        // Colonnes : step,type,amount,nameOrig,...
        String[] f = line.split(",", -1);
        if (f.length < 4) { reject(context, Quality.REJECTED_FIELDS, line); return; }

        int step;
        try {
            step = Integer.parseInt(f[0].trim());
        } catch (NumberFormatException e) { reject(context, Quality.REJECTED_STEP, line); return; }

        double amount;
        try {
            amount = Double.parseDouble(f[2].trim());
        } catch (NumberFormatException e) { reject(context, Quality.REJECTED_AMOUNT, line); return; }
        if (Double.isNaN(amount) || Double.isInfinite(amount) || amount < 0) {
            reject(context, Quality.REJECTED_AMOUNT, line);
            return;
        }

        String account = f[3].trim();
        if (account.isEmpty()) { reject(context, Quality.REJECTED_ID, line); return; }

        int typeIdx = -1;
        String type = f[1].trim();
        for (int i = 0; i < ProfileWritable.TYPES.length; i++) {
            if (ProfileWritable.TYPES[i].equals(type)) { typeIdx = i; break; }
        }
        if (typeIdx < 0) { reject(context, Quality.REJECTED_TYPE, line); return; }

        outKey.set(account, step);
        outValue.setSingle(amount, typeIdx);
        context.write(outKey, outValue);
        context.getCounter(Quality.VALID).increment(1);
    }

    private void reject(Context context, Quality reason, String line)
            throws IOException, InterruptedException {
        context.getCounter(reason).increment(1);
        mos.write("rejected", NullWritable.get(), new Text(reason.name() + "\t" + line), "rejected/part");
    }

    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
        mos.close();
    }
}