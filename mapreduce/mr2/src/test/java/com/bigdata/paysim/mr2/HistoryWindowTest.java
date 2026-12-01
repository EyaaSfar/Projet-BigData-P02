package com.bigdata.paysim.mr2;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.Test;

/**
 * Jeu de contrôle T03.
 * Compte A : pas 1 (2 tx, somme 100, 1 CASH_OUT, 1 TRANSFER), pas 2 absent,
 * pas 3 (1 tx, somme 50), pas 30 (1 tx, somme 10, 1 CASH_OUT).
 */
public class HistoryWindowTest {

    private static HourProfile h(int step, long count, double sum, double max, long cashOut, long transfer) {
        return new HourProfile(step, count, sum, max, cashOut, transfer);
    }

    private static List<HourProfile> toy() {
        return new ArrayList<>(Arrays.asList(
                h(1, 2, 100, 80, 1, 1),
                h(3, 1, 50, 50, 0, 0),
                h(30, 1, 10, 10, 1, 0)
        ));
    }

    private static FeatureRow at(List<FeatureRow> rows, int step, boolean snapshot) {
        for (FeatureRow r : rows) {
            if (r.step == step && r.snapshot == snapshot) return r;
        }
        throw new AssertionError("ligne absente step=" + step + " snapshot=" + snapshot);
    }

    @Test
    public void firstStepHasNoHistory() {
        FeatureRow r = at(HistoryWindow.compute(toy()), 1, false);
        assertEquals(HistoryWindow.NO_HISTORY, r.windowStatus);
        assertEquals(0, r.countPast);
        assertEquals(0, r.count24);
        assertTrue(Double.isNaN(r.meanPast));
        assertTrue(Double.isNaN(r.tcRate24));
    }

    @Test
    public void missingHourIsNotMaterialized() {
        for (FeatureRow r : HistoryWindow.compute(toy())) {
            assertFalse("le pas 2 absent ne doit pas produire de ligne", r.step == 2);
        }
    }

    @Test
    public void step3UsesOnlyStep1() {
        FeatureRow r = at(HistoryWindow.compute(toy()), 3, false);
        assertEquals(HistoryWindow.INCOMPLETE, r.windowStatus);
        assertEquals(2, r.countPast);
        assertEquals(100.0, r.sumPast, 1e-9);
        assertEquals(50.0, r.meanPast, 1e-9);
        assertEquals(2, r.count24);
        assertEquals(100.0, r.sum24, 1e-9);
        assertEquals(1.0, r.tcRate24, 1e-9);
        assertEquals(1, r.cashOut24);
        assertEquals(1, r.transfer24);
    }

    @Test
    public void step30WindowExcludesOldHours() {
        FeatureRow r = at(HistoryWindow.compute(toy()), 30, false);
        assertEquals(HistoryWindow.EMPTY_WINDOW, r.windowStatus);
        assertEquals(3, r.countPast);
        assertEquals(150.0, r.sumPast, 1e-9);
        assertEquals(50.0, r.meanPast, 1e-9);
        assertEquals(0, r.count24);
        assertEquals(0.0, r.sum24, 1e-9);
        assertTrue(Double.isNaN(r.mean24));
        assertTrue(Double.isNaN(r.tcRate24));
    }

    @Test
    public void fullWindowAtStep25() {
        List<HourProfile> hours = toy();
        hours.add(h(25, 1, 5, 5, 0, 0));
        FeatureRow r = at(HistoryWindow.compute(hours), 25, false);
        assertEquals(HistoryWindow.OK, r.windowStatus);
        assertEquals(3, r.countPast);
        assertEquals(150.0, r.sumPast, 1e-9);
        assertEquals(3, r.count24);
        assertEquals(150.0, r.sum24, 1e-9);
        assertEquals(2.0 / 3.0, r.tcRate24, 1e-9);
    }

    @Test
    public void snapshotIncludesLastHour() {
        FeatureRow r = at(HistoryWindow.compute(toy()), 31, true);
        assertEquals(HistoryWindow.OK, r.windowStatus);
        assertEquals(4, r.countPast);
        assertEquals(160.0, r.sumPast, 1e-9);
        assertEquals(40.0, r.meanPast, 1e-9);
        assertEquals(1, r.count24);
        assertEquals(10.0, r.sum24, 1e-9);
        assertEquals(1.0, r.tcRate24, 1e-9);
    }

    @Test
    public void futureTransactionDoesNotChangePastStep() {
        List<FeatureRow> before = HistoryWindow.compute(toy());
        List<HourProfile> withFuture = toy();
        withFuture.add(h(31, 5, 99999, 99999, 5, 0));
        List<FeatureRow> after = HistoryWindow.compute(withFuture);

        for (FeatureRow old : before) {
            if (old.snapshot || old.step > 30) continue;
            assertTrue("le pas " + old.step + " a change apres une transaction future",
                    old.sameNumbers(at(after, old.step, false)));
        }
        assertFalse(at(before, 31, true).sameNumbers(at(after, 32, true)));
    }

    @Test
    public void parsesMr1Line() {
        Mr1ProfileLine.Parsed p = Mr1ProfileLine.parse(
                "A\t1\t2\t100.00\t50.00\t80.00\t0\t1\t0\t0\t1");
        assertEquals(Mr1ProfileLine.Reject.OK, p.reject);
        assertEquals("A", p.line.account);
        assertEquals(1, p.line.profile.step);
        assertEquals(2, p.line.profile.count);
        assertEquals(100.0, p.line.profile.sum, 1e-9);
        assertEquals(1, p.line.profile.cashOut);
        assertEquals(1, p.line.profile.transfer);
    }

    @Test
    public void rejectsShortLine() {
        assertEquals(Mr1ProfileLine.Reject.BAD_FIELDS, Mr1ProfileLine.parse("A\t1\t2").reject);
    }
}
