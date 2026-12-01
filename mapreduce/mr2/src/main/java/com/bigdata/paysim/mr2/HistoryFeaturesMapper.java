package com.bigdata.paysim.mr2;

import java.io.IOException;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;

/** Lit /p02/mr1/account_step/ et émet la clé (compte, step). */
public class HistoryFeaturesMapper extends Mapper<LongWritable, Text, AccountStepKey, HourProfileWritable> {

    public enum Quality {
        LINES_READ, HEADER_SKIPPED, VALID,
        REJECTED_FIELDS, REJECTED_STEP, REJECTED_COUNT, REJECTED_AMOUNT, REJECTED_ID
    }

    private final AccountStepKey outKey = new AccountStepKey();
    private final HourProfileWritable outValue = new HourProfileWritable();
    private MultipleOutputs<AccountStepKey, HourProfileWritable> mos;

    @Override
    protected void setup(Context context) {
        mos = new MultipleOutputs<>(context);
    }

    @Override
    protected void map(LongWritable offset, Text value, Context context)
            throws IOException, InterruptedException {
        String line = value.toString();
        context.getCounter(Quality.LINES_READ).increment(1);
        Mr1ProfileLine.Parsed parsed = Mr1ProfileLine.parse(line);
        if (parsed.reject == Mr1ProfileLine.Reject.EMPTY) return;
        if (parsed.reject == Mr1ProfileLine.Reject.HEADER) {
            context.getCounter(Quality.HEADER_SKIPPED).increment(1);
            return;
        }
        if (parsed.reject != Mr1ProfileLine.Reject.OK) {
            reject(context, parsed.reject, line);
            return;
        }
        HourProfile p = parsed.line.profile;
        outKey.set(parsed.line.account, p.step);
        outValue.set(p.step, p.count, p.sum, p.max, p.cashOut, p.transfer);
        context.write(outKey, outValue);
        context.getCounter(Quality.VALID).increment(1);
    }

    private void reject(Context context, Mr1ProfileLine.Reject reason, String line)
            throws IOException, InterruptedException {
        Quality counter;
        switch (reason) {
            case BAD_STEP: counter = Quality.REJECTED_STEP; break;
            case BAD_COUNT: counter = Quality.REJECTED_COUNT; break;
            case BAD_AMOUNT: counter = Quality.REJECTED_AMOUNT; break;
            case BAD_ACCOUNT: counter = Quality.REJECTED_ID; break;
            default: counter = Quality.REJECTED_FIELDS; break;
        }
        context.getCounter(counter).increment(1);
        mos.write("rejected", NullWritable.get(), new Text(reason.name() + "\t" + line.trim()),
                "rejected/part");
    }

    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
        mos.close();
    }
}
