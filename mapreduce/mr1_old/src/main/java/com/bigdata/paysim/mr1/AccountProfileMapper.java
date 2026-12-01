package com.bigdata.paysim.mr1;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

/**
 * MR1 Mapper — Profils Compte/Heure
 *
 * Input  : CSV PaySim (une ligne = une transaction)
 * Output : clé = "nameOrig\ttype\thour", valeur = "amount\tisFraud"
 *
 * Colonnes attendues (index 0-based):
 *  0: step, 1: type, 2: amount, 3: nameOrig, 4: oldbalanceOrg,
 *  5: newbalanceOrig, 6: nameDest, 7: oldbalanceDest, 8: newbalanceDest,
 *  9: isFraud, 10: isFlaggedFraud
 */
public class AccountProfileMapper extends Mapper<Object, Text, Text, Text> {

    private static final int IDX_STEP        = 0;
    private static final int IDX_TYPE        = 1;
    private static final int IDX_AMOUNT      = 2;
    private static final int IDX_NAME_ORIG   = 3;
    private static final int IDX_IS_FRAUD    = 9;

    private final Text outKey   = new Text();
    private final Text outValue = new Text();

    @Override
    protected void map(Object key, Text value, Context context)
            throws IOException, InterruptedException {

        String line = value.toString().trim();

        // Ignorer l'en-tête
        if (line.startsWith("step") || line.isEmpty()) return;

        String[] fields = line.split(",", -1);
        if (fields.length < 11) return;

        try {
            int    step     = Integer.parseInt(fields[IDX_STEP].trim());
            String type     = fields[IDX_TYPE].trim();
            double amount   = Double.parseDouble(fields[IDX_AMOUNT].trim());
            String nameOrig = fields[IDX_NAME_ORIG].trim();
            int    isFraud  = Integer.parseInt(fields[IDX_IS_FRAUD].trim());

            // Heure dans la journée : step % 24 (chaque step = 1 heure PaySim)
            int hour = step % 24;

            // Clé composite : compte + type + heure
            outKey.set(nameOrig + "\t" + type + "\t" + hour);

            // Valeur : montant + flag fraude
            outValue.set(amount + "\t" + isFraud);

            context.write(outKey, outValue);

        } catch (NumberFormatException e) {
            // Ligne malformée ignorée — le compteur permet de les tracer
            context.getCounter("PaySim", "MalformedLines").increment(1);
        }
    }
}
