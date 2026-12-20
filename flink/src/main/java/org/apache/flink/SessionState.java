package com.demo.flink;

import java.util.HashMap;

/** État d'une session (clé Flink = user_session). */
public class SessionState {
    public HashMap<Long, ItemState> items = new HashMap<Long, ItemState>();

    // contrôle d'ordre : dernier événement reconnu de la session
    public boolean hasLast;
    public long lastTs, lastRow;
    public int lastRank;
    public long outOfOrder;

    // item_alternation : retours vers un produit déjà vu, après un autre produit
    public boolean hasPrevView;
    public long prevViewItem;
    public long returnCount;
    public long firstReturnTs, firstReturnRow, lastReturnTs, lastReturnRow;
    public Long firstReturnCategory;
    public Double firstReturnPrice;

    public SessionState() { }
}
