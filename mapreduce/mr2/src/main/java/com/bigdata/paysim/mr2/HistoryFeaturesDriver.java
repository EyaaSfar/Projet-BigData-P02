package com.bigdata.paysim.mr2;

import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Counter;
import org.apache.hadoop.mapreduce.CounterGroup;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.LazyOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.GenericOptionsParser;

/**
 * MR2 — indicateurs historiques strictement passés.
 *
 * Usage :
 *   hadoop jar mr2-history-features.jar com.bigdata.paysim.mr2.HistoryFeaturesDriver \
 *       /p02/mr1/account_step /p02/mr2/features_history /p02/mr2/quality
 *
 * Pas de Combiner : une fenêtre temporelle n'est pas associative.
 * Le partitionnement par compte réunit les heures d'un compte, au prix d'un skew
 * si quelques comptes concentrent l'activité.
 * Une sortie déjà présente n'est jamais écrasée.
 */
public class HistoryFeaturesDriver {

    public static void main(String[] rawArgs) throws Exception {
        Configuration conf = new Configuration();
        String[] args = new GenericOptionsParser(conf, rawArgs).getRemainingArgs();
        if (args.length != 3) {
            System.err.println("Usage: HistoryFeaturesDriver <mr1_input> <features_output> <quality_dir>");
            System.exit(2);
        }
        Path input = new Path(args[0]);
        Path output = new Path(args[1]);
        Path quality = new Path(args[2]);

        FileSystem fs = FileSystem.get(conf);
        if (fs.exists(output)) {
            System.err.println("Sortie deja presente, non ecrasee : " + output);
            System.exit(2);
        }
        if (fs.exists(quality)) {
            System.err.println("Dossier qualite deja present, non ecrase : " + quality);
            System.exit(2);
        }

        conf.set("mapreduce.output.textoutputformat.separator", "\t");
        Job job = Job.getInstance(conf, "P02-MR2-past-history-features");
        job.setJarByClass(HistoryFeaturesDriver.class);

        job.setMapperClass(HistoryFeaturesMapper.class);
        job.setReducerClass(HistoryFeaturesReducer.class);
        job.setPartitionerClass(AccountPartitioner.class);
        job.setGroupingComparatorClass(AccountGroupingComparator.class);

        job.setMapOutputKeyClass(AccountStepKey.class);
        job.setMapOutputValueClass(HourProfileWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        MultipleOutputs.addNamedOutput(job, "rejected", TextOutputFormat.class,
                NullWritable.class, Text.class);
        LazyOutputFormat.setOutputFormatClass(job, TextOutputFormat.class);

        FileInputFormat.addInputPath(job, input);
        FileOutputFormat.setOutputPath(job, output);

        boolean ok = job.waitForCompletion(true);
        if (!ok) System.exit(1);

        fs.mkdirs(quality);
        Path rejected = new Path(output, "rejected");
        if (fs.exists(rejected)) {
            if (!fs.rename(rejected, new Path(quality, "rejected"))) {
                System.err.println("Impossible de deplacer les rejets vers " + quality);
                System.exit(1);
            }
        }
        writeText(fs, new Path(quality, "schema.tsv"), schema());
        writeText(fs, new Path(quality, "counters.tsv"), counters(job));
        System.exit(0);
    }

    private static void writeText(FileSystem fs, Path path, String body) throws Exception {
        try (OutputStreamWriter w = new OutputStreamWriter(fs.create(path), StandardCharsets.UTF_8)) {
            w.write(body);
        }
    }

    private static String schema() {
        return ""
                + "column\tdescription\n"
                + "account\tcompte emetteur nameOrig\n"
                + "step\tpas evalue ; les statistiques utilisent uniquement les pas < step\n"
                + "record_type\tFEATURE pour un pas observe, SNAPSHOT pour l'etat fige apres le dernier pas\n"
                + "window_status\tNO_HISTORY, INCOMPLETE (moins de 24 pas d'anciennete), EMPTY_WINDOW, OK\n"
                + "count_past\tnombre d'operations sur les pas < step\n"
                + "sum_past\tsomme des montants sur les pas < step\n"
                + "mean_past\tmoyenne historique ; NA si count_past = 0\n"
                + "count_24\tnombre d'operations sur [step-24, step-1]\n"
                + "sum_24\tsomme des montants sur [step-24, step-1]\n"
                + "mean_24\tmoyenne de la fenetre ; NA si count_24 = 0\n"
                + "tc_rate_24\t(CASH_OUT + TRANSFER) / count_24 ; NA si count_24 = 0\n"
                + "cash_out_24\teffectif CASH_OUT dans la fenetre\n"
                + "transfer_24\teffectif TRANSFER dans la fenetre\n"
                + "\n"
                + "note\tL'ecart du montant courant a mean_past est calcule au scoring : amount - mean_past.\n"
                + "note\tUne heure sans profil n'est pas materialisee : elle contribue 0 a la fenetre.\n"
                + "note\tAucun isFraud ni solde n'entre dans ces colonnes.\n";
    }

    private static String counters(Job job) throws Exception {
        StringBuilder sb = new StringBuilder("group\tname\tvalue\n");
        for (CounterGroup group : job.getCounters()) {
            for (Counter c : group) {
                sb.append(group.getName()).append('\t')
                        .append(c.getName()).append('\t')
                        .append(c.getValue()).append('\n');
            }
        }
        return sb.toString();
    }
}
