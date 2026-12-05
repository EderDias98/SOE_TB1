package br.ufes.soe.cripto.dominio;

import br.ufes.soe.cripto.dominio.AllenAlgebra.Relacao;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;

class AllenAlgebraTest {

    private static final double EPS = 1.0;

    /** Um caso por relação: A = [aIni, aFim], B = [bIni, bFim]. */
    @ParameterizedTest(name = "{4}: A=[{0},{1}] B=[{2},{3}]")
    @CsvSource({
            "0, 10, 20, 30, BEFORE",
            "0, 10, 10, 30, MEETS",
            "0, 20, 10, 30, OVERLAPS",
            "0, 10,  0, 30, STARTS",
            "10, 20, 0, 30, DURING",
            "20, 30, 0, 30, FINISHES",
            "0, 30,  0, 30, EQUALS",
            "20, 30, 0, 10, AFTER",
            "10, 30, 0, 10, MET_BY",
            "10, 30, 0, 20, OVERLAPPED_BY",
            "0, 30,  0, 10, STARTED_BY",
            "0, 30, 10, 20, CONTAINS",
            "0, 30, 20, 30, FINISHED_BY",
    })
    void classificaAsTrezeRelacoes(double aIni, double aFim, double bIni, double bFim, Relacao esperada) {
        assertThat(AllenAlgebra.classificar(aIni, aFim, bIni, bFim, EPS)).isEqualTo(esperada);
        // propriedade da álgebra: trocar A e B dá a relação inversa
        assertThat(AllenAlgebra.classificar(bIni, bFim, aIni, aFim, EPS)).isEqualTo(esperada.inversa());
    }

    @ParameterizedTest
    @CsvSource({
            "0, 10.4, 10, 30, MEETS",      // fim de A e início de B a 0,4 s: dentro da tolerância
            "0.5, 30, 0, 29.6, EQUALS",
    })
    void usaToleranciaNasIgualdades(double aIni, double aFim, double bIni, double bFim, Relacao esperada) {
        assertThat(AllenAlgebra.classificar(aIni, aFim, bIni, bFim, EPS)).isEqualTo(esperada);
    }
}
