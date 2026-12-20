package com.demo.flink;

import java.io.Serializable;

/**
 * Paramètres des motifs. Les valeurs par défaut reprennent profiles/rees46.toml et rules.toml du moteur Python :
 * toute modification doit être faite aux deux endroits pour que les résultats restent comparables.
 */
public class PatternParams implements Serializable {
    private static final long serialVersionUID = 1L;

    // profil : action logique -> valeur de la colonne event_type dans le jeu
    public String viewValue = "view";
    public String addValue = "cart";
    public String removeValue = "remove_from_cart";
    public String completeValue = "purchase";

    // rules.toml : repeated_view (le plus petit des seuils testés) et item_alternation
    public long minRepeat = 2;
    public long minReturns = 1;

    public PatternParams() { }
}
