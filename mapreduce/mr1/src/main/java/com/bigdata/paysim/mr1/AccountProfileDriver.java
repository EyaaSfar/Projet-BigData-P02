package com.bigdata.paysim.mr1;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.LazyOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.GenericOptionsParser;

public class AccountProfileDriver {

    public static void main(String[] rawArgs) throws Exception {
        Configuration conf = new Configuration();
        String[] args = new GenericOptionsParser(conf, rawArgs).getRemainingArgs();
        if (args.length != 3) {
            System.err.println("Usage: AccountProfileDriver <input> <output> <rejected_dir>");
            System.exit(2);
        }
        Path input = new Path(args[0]);
        Path output = new Path(args[1]);
        Path rejectedDest = new Path(args[2]);

        Job job = Job.getInstance(conf, "P02-MR1-account-step-profiles");
        job.setJarByClass(AccountProfileDriver.class);

        job.setMapperClass(AccountProfileMapper.class);
        job.setCombinerClass(AccountProfileCombiner.class);
        job.setReducerClass(AccountProfileReducer.class);

        job.setMapOutputKeyClass(AccountStepKey.class);
        job.setMapOutputValueClass(ProfileWritable.class);
        job.setOutputKeyClass(AccountStepKey.class);
        job.setOutputValueClass(Text.class);

        MultipleOutputs.addNamedOutput(job, "rejected", TextOutputFormat.class,
                NullWritable.class, Text.class);
        LazyOutputFormat.setOutputFormatClass(job, TextOutputFormat.class);

        FileInputFormat.addInputPath(job, input);
        // Hadoop refuse d'écraser un dossier de sortie existant : aucune sortie validée n'est perdue.
        FileOutputFormat.setOutputPath(job, output);

        boolean ok = job.waitForCompletion(true);

        if (ok) {
            FileSystem fs = FileSystem.get(conf);
            Path rej = new Path(output, "rejected");
            if (fs.exists(rej)) {
                if (fs.exists(rejectedDest)) {
                    System.err.println("Dossier de rejets deja existant, non ecrase : " + rejectedDest);
                } else {
                    fs.mkdirs(rejectedDest.getParent());
                    fs.rename(rej, rejectedDest);
                }
            }
        }
        System.exit(ok ? 0 : 1);
    }
}