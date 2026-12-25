package routes

import (
	"strings"

	"github.com/antonybholmes/go-geneconv"
	"github.com/antonybholmes/go-geneconv/db"
	"github.com/antonybholmes/go-web"
	"github.com/gin-gonic/gin"
)

type ReqParams struct {
	Searches []string `json:"searches"`
	Exact    bool     `json:"exact"`
}

func parseParamsFromPost(c *gin.Context) (*ReqParams, error) {
	var params ReqParams

	if err := c.Bind(&params); err != nil {
		return nil, err
	}

	return &params, nil
}

func ConvertRoute(c *gin.Context) {
	fromSpecies := c.Param("from")
	toSpecies := c.Param("to")

	params, err := parseParamsFromPost(c)

	if err != nil {
		c.Error(err)
		return
	}

	var ret geneconv.ConversionResults

	fromSpecies = strings.ToLower(fromSpecies)

	if fromSpecies == geneconv.SpeciesHuman {
		ret.From = geneconv.HumanTaxo
		ret.To = geneconv.MouseTaxo
	} else {
		ret.From = geneconv.MouseTaxo
		ret.To = geneconv.HumanTaxo
	}

	// limit size of ret.Conversions to the number of searches
	conversions := params.Searches[0:min(len(params.Searches), geneconv.MaxSearches)]

	for _, search := range conversions {
		// Don't care about the errors, just plug empty list into failures
		conversion, _ := db.Convert(search,
			fromSpecies,
			toSpecies,
			params.Exact)

		ret.Conversions = append(ret.Conversions, conversion)
	}

	web.MakeDataResp(c, "", ret)
}
