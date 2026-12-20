package com.demo.flink;

/** État d'un couple (session, produit) : tout ce qu'il faut pour produire repeated_view et cart_without_observed_purchase. */
public class ItemState {
    // repeated_view : vues AVANT la première action « add » de ce produit
    public long viewsBeforeAdd;
    public boolean addSeen;
    public boolean viewEmitted;
    public long firstViewTs, firstViewRow, lastViewTs, lastViewRow;
    public Long firstViewCategory;
    public Double firstViewPrice;

    // cart_without_observed_purchase : tous les « add » de ce produit
    public long addCount;
    public boolean purchasedAfterAdd;      // un « complete » est arrivé après le premier « add »
    public long firstAddTs, firstAddRow, lastAddTs, lastAddRow;
    public Long firstAddCategory;
    public Double firstAddPrice;

    // item_alternation : ce produit a déjà été vu dans la session (toutes vues, avant ou après un add)
    public boolean viewedAny;

    public ItemState() { }
}
