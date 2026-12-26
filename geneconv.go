package geneconv

type (
	Taxonomy struct {
		Species string `json:"species"`
		Id      int    `json:"id"`
	}

	Gene struct {
		GeneId          string   `json:"geneId"`
		Symbol          string   `json:"symbol"`
		Ensembl         string   `json:"ensembl"`
		PreviousSymbols []string `json:"previousSymbols,omitempty"`
		Entrez          int      `json:"entrez"`
	}

	Mapping struct {
		From *Gene `json:"from"`
		To   *Gene `json:"to"`
	}

	Conversion struct {
		Search   string     `json:"search"`
		Mappings []*Mapping `json:"mappings"`
	}

	ConversionResults struct {
		From        Taxonomy      `json:"from"`
		To          Taxonomy      `json:"to"`
		Conversions []*Conversion `json:"conversions"`
	}
)

const (
	TaxonomyHumanId = 9606
	TaxonomyMouseId = 10090

	MaxSearches = 1000

	SpeciesHuman = "human"
	SpeciesMouse = "mouse"
)

var (
	HumanTaxo = Taxonomy{
		Id:      TaxonomyHumanId,
		Species: SpeciesHuman,
	}

	MouseTaxo = Taxonomy{
		Id:      TaxonomyMouseId,
		Species: SpeciesMouse,
	}
)
