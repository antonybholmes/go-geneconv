package geneconv

// const MOUSE_TO_HUMAN_EXACT_SQL = `SELECT human.gene_id, human.gene_symbol, human.aliases, human.entrez, human.refseq, human.ensembl
// 	FROM mouse_terms, conversion, human
//  	WHERE LOWER(mouse_terms.term) = LOWER(?1) AND conversion.mouse_gene_id = mouse_terms.gene_id AND human.gene_id = conversion.human_gene_id`

// const HUMAN_TO_MOUSE_EXACT_SQL = `SELECT mouse.gene_id, mouse.gene_symbol, mouse.aliases, mouse.entrez, mouse.refseq, mouse.ensembl
// 	FROM human_terms, conversion, mouse
// 	WHERE LOWER(human_terms.term) = LOWER(?1) AND conversion.human_gene_id = human_terms.gene_id AND mouse.gene_id = conversion.mouse_gene_id`

// const MOUSE_TO_HUMAN_SQL = `SELECT human.gene_id, human.gene_symbol, human.aliases, human.entrez, human.refseq, human.ensembl
// 	FROM mouse_terms, conversion, human
//  	WHERE mouse_terms.term LIKE ?1 AND conversion.mouse_gene_id = mouse_terms.gene_id AND human.gene_id = conversion.human_gene_id`

// const HUMAN_TO_MOUSE_SQL = `SELECT mouse.gene_id, mouse.gene_symbol, mouse.aliases, mouse.entrez, mouse.refseq, mouse.ensembl
// 	FROM human_terms, conversion, mouse
// 	WHERE human_terms.term LIKE ?1 AND conversion.human_gene_id = human_terms.gene_id AND mouse.gene_id = conversion.mouse_gene_id`

// const MOUSE_SQL = `SELECT mouse.gene_id, mouse.gene_symbol, mouse.aliases, mouse.entrez, mouse.refseq, mouse.ensembl
// 	FROM mouse_terms, mouse
//  	WHERE mouse_terms.term LIKE ?1 AND mouse.gene_id = mouse_terms.gene_id`

// const HUMAN_SQL = `SELECT human.gene_id, human.gene_symbol, human.aliases, human.entrez, human.refseq, human.ensembl
// 	FROM human_terms, human
//  	WHERE human_terms.term LIKE ?1 AND human.gene_id = human_terms.gene_id`

// const MOUSE_EXACT_SQL = `SELECT mouse.gene_id, mouse.gene_symbol, mouse.aliases, mouse.entrez, mouse.refseq, mouse.ensembl
// 	FROM mouse_terms, mouse
// 	WHERE LOWER(mouse_terms.term) = LOWER(?1) AND mouse.gene_id = mouse_terms.gene_id`

// const HUMAN_EXACT_SQL = `SELECT human.gene_id, human.gene_symbol, human.aliases, human.entrez, human.refseq, human.ensembl
// 	FROM human_terms, human
// 	WHERE LOWER(human_terms.term) = LOWER(?1) AND human.gene_id = human_terms.gene_id`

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
