package com.demo.flink;

/**
 * Événement lu dans le topic Kafka (contrat produit par python/rees46/producer_rees46_events.py).
 * Classe "POJO Flink" : champs publics non finaux + constructeur sans argument (sérialisation native, sans Kryo).
 * Seuls les champs utiles aux motifs sont conservés ; brand, category_code et user_id sont ignorés à la lecture.
 */
public class RawEvent {
    public long sourceRow;
    public long tsMs;            // millisecondes UTC
    public String eventType;     // valeur brute du jeu : view, cart, purchase, remove_from_cart
    public long productId;
    public Long categoryId;      // null si absent
    public Double price;         // null si absent
    public String userSession;

    public RawEvent() { }
}
