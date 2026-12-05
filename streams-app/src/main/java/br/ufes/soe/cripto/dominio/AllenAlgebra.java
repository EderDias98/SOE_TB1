package br.ufes.soe.cripto.dominio;

/**
 * Álgebra de intervalos de Allen: classifica a relação entre dois intervalos A = [aIni, aFim] e
 * B = [bIni, bFim] numa das 13 relações. Como timestamps reais quase nunca coincidem, as
 * igualdades usam uma tolerância ε (em segundos).
 */
public final class AllenAlgebra {

    public enum Relacao {
        BEFORE, MEETS, OVERLAPS, STARTS, DURING, FINISHES, EQUALS,
        AFTER, MET_BY, OVERLAPPED_BY, STARTED_BY, CONTAINS, FINISHED_BY;

        /** A relação vista do outro intervalo (A r B  ⇔  B inversa(r) A). */
        public Relacao inversa() {
            return switch (this) {
                case BEFORE -> AFTER;
                case AFTER -> BEFORE;
                case MEETS -> MET_BY;
                case MET_BY -> MEETS;
                case OVERLAPS -> OVERLAPPED_BY;
                case OVERLAPPED_BY -> OVERLAPS;
                case STARTS -> STARTED_BY;
                case STARTED_BY -> STARTS;
                case DURING -> CONTAINS;
                case CONTAINS -> DURING;
                case FINISHES -> FINISHED_BY;
                case FINISHED_BY -> FINISHES;
                case EQUALS -> EQUALS;
            };
        }
    }

    private AllenAlgebra() {
    }

    public static Relacao classificar(double aIni, double aFim, double bIni, double bFim, double epsilon) {
        if (aFim < aIni || bFim < bIni) {
            throw new IllegalArgumentException("Intervalo com fim antes do início");
        }
        boolean iniciosIguais = igual(aIni, bIni, epsilon);
        boolean finsIguais = igual(aFim, bFim, epsilon);

        if (iniciosIguais && finsIguais) {
            return Relacao.EQUALS;
        }
        if (iniciosIguais) {
            return aFim < bFim ? Relacao.STARTS : Relacao.STARTED_BY;
        }
        if (finsIguais) {
            return aIni > bIni ? Relacao.FINISHES : Relacao.FINISHED_BY;
        }
        if (igual(aFim, bIni, epsilon)) {
            return Relacao.MEETS;
        }
        if (igual(bFim, aIni, epsilon)) {
            return Relacao.MET_BY;
        }
        if (aFim < bIni) {
            return Relacao.BEFORE;
        }
        if (bFim < aIni) {
            return Relacao.AFTER;
        }
        if (aIni < bIni && aFim > bFim) {
            return Relacao.CONTAINS;
        }
        if (aIni > bIni && aFim < bFim) {
            return Relacao.DURING;
        }
        return aIni < bIni ? Relacao.OVERLAPS : Relacao.OVERLAPPED_BY;
    }

    private static boolean igual(double x, double y, double epsilon) {
        return Math.abs(x - y) <= epsilon;
    }
}
