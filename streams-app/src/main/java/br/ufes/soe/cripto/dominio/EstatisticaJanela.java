package br.ufes.soe.cripto.dominio;

import java.util.ArrayList;
import java.util.List;

/**
 * Janela móvel por evento (como o MonitorAnomaliaZScore da etapa 1): guarda as cotações dos
 * últimos N segundos e calcula μ, σ amostral e o Z-Score da cotação mais recente.
 */
public record EstatisticaJanela(List<Amostra> amostras) {

    public record Amostra(double ts, double preco) {
    }

    public static EstatisticaJanela vazia() {
        return new EstatisticaJanela(List.of());
    }

    /** Acrescenta a cotação e descarta as anteriores a {@code ts - janelaSegundos}. */
    public EstatisticaJanela com(double ts, double preco, double janelaSegundos) {
        List<Amostra> novas = new ArrayList<>(amostras.size() + 1);
        double limite = ts - janelaSegundos;
        for (Amostra a : amostras) {
            if (a.ts() >= limite) {
                novas.add(a);
            }
        }
        novas.add(new Amostra(ts, preco));
        return new EstatisticaJanela(novas);
    }

    /** Resumo da última cotação, ou {@code null} se ainda não há amostras suficientes ou σ = 0. */
    public ResumoZScore resumo(String moeda, int minAmostras) {
        int n = amostras.size();
        if (n < Math.max(minAmostras, 2)) {
            return null;
        }
        double soma = 0;
        for (Amostra a : amostras) {
            soma += a.preco();
        }
        double media = soma / n;
        double somaQuadrados = 0;
        for (Amostra a : amostras) {
            double d = a.preco() - media;
            somaQuadrados += d * d;
        }
        double desvio = Math.sqrt(somaQuadrados / (n - 1));
        if (desvio == 0) {
            return null;
        }
        Amostra ultima = amostras.get(n - 1);
        double z = (ultima.preco() - media) / desvio;
        return new ResumoZScore(moeda, ultima.preco(), media, desvio, z, ultima.ts(), n);
    }
}
