package com.bigdata.paysim.mr1;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * MR1 Driver — Profils Compte/Heure
 *
 * Usage:
 *   hadoop jar mr1-account-profiles.jar \
 *     com.bigdata.paysim.mr1.AccountProfileDriver \
 *     /paysim/input /paysim/output/mr1_profiles
 *
 * Sortie TSV par ligne :
 *   nameOrig  type  hour  count  totalAmount  avgAmount  fraudCount  fraudRate
 */
public class AccountProfileDriver extends Configured implements Tool {

    @Override
    public int run(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: AccountProfileDriver <inputPath> <outputPath>");
            return 1;
        }

        Configuration conf = getConf();
        conf.set("mapreduce.output.textoutputformat.separator", "\t");

        Job job = Job.getInstance(conf, "PaySim MR1 - Account/Hour Profiles");
        job.setJarByClass(AccountProfileDriver.class);

        // Mapper / Reducer
        job.setMapperClass(AccountProfileMapper.class);
        job.setReducerClass(AccountProfileReducer.class);

        // Types de sortie
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        // Format I/O
        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);

        // Nombre de reducers (ajustable selon cluster)
        job.setNumReduceTasks(4);

        // Chemins
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        // Supprimer la sortie existante si nécessaire
        Path outputPath = new Path(args[1]);
        outputPath.getFileSystem(conf).delete(outputPath, true);

        boolean success = job.waitForCompletion(true);

        if (success) {
            System.out.println("[MR1] Job terminé avec succès.");
            System.out.println("[MR1] Lignes traitées : " +
                    job.getCounters().findCounter("PaySim", "MalformedLines").getValue() +
                    " lignes malformées ignorées.");
        }

        return success ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        int exitCode = ToolRunner.run(new AccountProfileDriver(), args);
        System.exit(exitCode);
    }
}
