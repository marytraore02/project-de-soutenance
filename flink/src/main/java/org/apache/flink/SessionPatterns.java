package com.demo.flink;

import java.util.List;
import java.util.Map;

/**
 * Logique des trois motifs, sans aucune dépendance Flink (donc testable seule).
 *
 * Reproduit EXACTEMENT les détecteurs du moteur Python (pattern_engine/engine.py), avec une seule ligne par clé :
 *  - repeated_view  (clé session+produit) : vues AVANT la première action add du produit ; ligne si compte >= minRepeat.
 *                    Émise dès l'arrivée de l'add (la répétition est alors terminée), sinon en fin de flux.
 *  - cart_without_observed_purchase (clé session+produit) : au moins un add et aucun achat après le PREMIER add.
 *                    Émise en fin de flux (rien ne prouve avant qu'aucun achat ne viendra).
 *  - item_alternation (clé session) : retour vers un produit déjà vu, après un autre produit (A B A, A B C A...).
 *                    Une ligne par session, en fin de flux.
 *
 * Hypothèse de fonctionnement : les événements d'une session arrivent dans l'ordre (horodatage, rang de l'action,
 * source_row). C'est garanti par le producteur (clé = user_session -> une seule partition, ordre du fichier).
 * Tout écart est compté dans SessionState.outOfOrder ; l'événement est tout de même traité.
 */
public final class SessionPatterns {
    public static final int VIEW = 0, ADD = 1, REMOVE = 2, COMPLETE = 3;   // = ordre de départage du profil

    public static final String REPEATED_VIEW = "repeated_view";
    public static final String CART_WITHOUT_PURCHASE = "cart_without_observed_purchase";
    public static final String ITEM_ALTERNATION = "item_alternation";

    private SessionPatterns() { }

    /** Code de l'action logique, ou -1 si le type d'événement n'est pas déclaré (événement alors ignoré, comme en Python). */
    public static int actionCode(PatternParams p, String eventType) {
        if (eventType.equals(p.viewValue)) return VIEW;
        if (eventType.equals(p.addValue)) return ADD;
        if (eventType.equals(p.removeValue)) return REMOVE;
        if (eventType.equals(p.completeValue)) return COMPLETE;
        return -1;
    }

    /** Traite un événement. Retourne false si l'événement est ignoré (action non déclarée). */
    public static boolean onEvent(PatternParams p, SessionState s, RawEvent e, List<Match> out) {
        int code = actionCode(p, e.eventType);
        if (code < 0) return false;

        if (s.hasLast && compare(e.tsMs, code, e.sourceRow, s.lastTs, s.lastRank, s.lastRow) < 0) s.outOfOrder++;
        s.hasLast = true;
        s.lastTs = e.tsMs;
        s.lastRank = code;
        s.lastRow = e.sourceRow;

        ItemState it = s.items.get(e.productId);
        if (it == null) {
            it = new ItemState();
            s.items.put(e.productId, it);
        }

        if (code == VIEW) {
            if (!it.addSeen) {
                if (it.viewsBeforeAdd == 0) {
                    it.firstViewTs = e.tsMs; it.firstViewRow = e.sourceRow;
                    it.firstViewCategory = e.categoryId; it.firstViewPrice = e.price;
                }
                it.viewsBeforeAdd++;
                it.lastViewTs = e.tsMs; it.lastViewRow = e.sourceRow;
            }
            boolean returned = it.viewedAny && s.hasPrevView && s.prevViewItem != e.productId;
            if (returned) {
                if (s.returnCount == 0) {
                    s.firstReturnTs = e.tsMs; s.firstReturnRow = e.sourceRow;
                    s.firstReturnCategory = e.categoryId; s.firstReturnPrice = e.price;
                }
                s.returnCount++;
                s.lastReturnTs = e.tsMs; s.lastReturnRow = e.sourceRow;
            }
            it.viewedAny = true;
            s.hasPrevView = true;
            s.prevViewItem = e.productId;
        } else if (code == ADD) {
            if (!it.addSeen) {
                it.addSeen = true;
                if (!it.viewEmitted && it.viewsBeforeAdd >= p.minRepeat) {
                    out.add(repeatedView(p, e.userSession, e.productId, it, true));
                    it.viewEmitted = true;
                }
            }
            if (it.addCount == 0) {
                it.firstAddTs = e.tsMs; it.firstAddRow = e.sourceRow;
                it.firstAddCategory = e.categoryId; it.firstAddPrice = e.price;
            }
            it.addCount++;
            it.lastAddTs = e.tsMs; it.lastAddRow = e.sourceRow;
        } else if (code == COMPLETE) {
            if (it.addCount > 0) it.purchasedAfterAdd = true;
        }
        // REMOVE : déclaré mais sans effet sur ces trois motifs (les règles qui l'utilisent sont reportées)
        return true;
    }

    /** Fin de flux : émet tout ce qui n'a pas pu être décidé avant. */
    public static void onEnd(PatternParams p, String session, SessionState s, List<Match> out) {
        for (Map.Entry<Long, ItemState> entry : s.items.entrySet()) {
            long product = entry.getKey();
            ItemState it = entry.getValue();
            if (!it.viewEmitted && it.viewsBeforeAdd >= p.minRepeat) {
                out.add(repeatedView(p, session, product, it, it.addSeen));
                it.viewEmitted = true;
            }
            if (it.addCount > 0 && !it.purchasedAfterAdd) out.add(cartWithoutPurchase(session, product, it));
        }
        if (s.returnCount >= p.minReturns && s.returnCount > 0) out.add(itemAlternation(p, session, s));
    }

    private static Match repeatedView(PatternParams p, String session, long product, ItemState it, boolean untilObserved) {
        Match m = base(REPEATED_VIEW, "repetition", session, product, it.firstViewTs, it.lastViewTs);
        m.eventSequence = "viewx" + it.viewsBeforeAdd;
        m.eventCount = it.viewsBeforeAdd;
        m.thresholdUsed = (double) p.minRepeat;
        m.categoryId = it.firstViewCategory;
        m.price = it.firstViewPrice;
        m.untilObserved = untilObserved;
        m.firstSourceRow = it.firstViewRow;
        m.lastSourceRow = it.lastViewRow;
        return m;
    }

    private static Match cartWithoutPurchase(String session, long product, ItemState it) {
        Match m = base(CART_WITHOUT_PURCHASE, "no_outcome", session, product, it.firstAddTs, it.lastAddTs);
        m.eventSequence = "add-without-complete";
        m.eventCount = it.addCount;
        m.categoryId = it.firstAddCategory;
        m.price = it.firstAddPrice;
        m.firstSourceRow = it.firstAddRow;
        m.lastSourceRow = it.lastAddRow;
        return m;
    }

    private static Match itemAlternation(PatternParams p, String session, SessionState s) {
        Match m = base(ITEM_ALTERNATION, "item_return", session, null, s.firstReturnTs, s.lastReturnTs);
        m.eventSequence = "item-returns x" + s.returnCount;
        m.eventCount = s.returnCount;
        m.thresholdUsed = (double) p.minReturns;
        m.categoryId = s.firstReturnCategory;
        m.price = s.firstReturnPrice;
        m.firstSourceRow = s.firstReturnRow;
        m.lastSourceRow = s.lastReturnRow;
        return m;
    }

    private static Match base(String id, String type, String session, Long product, long firstTs, long lastTs) {
        Match m = new Match();
        m.patternId = id;
        m.patternType = type;
        m.userSession = session;
        m.productId = product;
        m.firstTs = firstTs;
        m.lastTs = lastTs;
        m.timeDifferenceS = (lastTs - firstTs) / 1000.0;
        return m;
    }

    private static int compare(long ts, int rank, long row, long ts2, int rank2, long row2) {
        if (ts != ts2) return ts < ts2 ? -1 : 1;
        if (rank != rank2) return rank < rank2 ? -1 : 1;
        return row < row2 ? -1 : (row > row2 ? 1 : 0);
    }
}
