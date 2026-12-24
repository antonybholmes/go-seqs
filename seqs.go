package seqs

import (
	"github.com/antonybholmes/go-dna"
	_ "github.com/mattn/go-sqlite3"
)

type (
	ReadBin struct {
		Start int     `json:"s"`
		End   int     `json:"e"`
		Count float64 `json:"c"`
	}

	SampleBinCounts struct {
		Id string `json:"id"`
		//Name    string     `json:"name"`
		Bins    []*ReadBin `json:"bins"`
		YMax    float64    `json:"ymax"`
		BinSize int        `json:"binSize"`
		//BpmScaleFactor float64    `json:"bpmScaleFactor"`
		//Reads int `json:"reads,"`

		// sum of all reads falling in all bins, which
		// can be higher than total reads in sample if some reads fall in multiple bins
		BinReads int `json:"binReads,omitempty"`
	}

	Platform struct {
		Genome   string `json:"genome"`
		Assembly string `json:"assembly"`
		Platform string `json:"platform"`
	}

	Dataset struct {
		Id          string    `json:"id"`
		Genome      string    `json:"genome"`
		Assembly    string    `json:"assembly"`
		Platform    string    `json:"platform"`
		Institution string    `json:"institution"`
		Name        string    `json:"name"`
		Samples     []*Sample `json:"samples"`
	}

	Tag struct {
		Name  string `json:"name"`
		Value string `json:"value"`
	}

	Sample struct {
		Id          string `json:"id"`
		Genome      string `json:"genome"`
		Assembly    string `json:"assembly"`
		Technology  string `json:"technology"`
		Institution string `json:"institution"`
		Dataset     string `json:"dataset"`
		Name        string `json:"name"`
		Type        string `json:"type"`
		// Url is the internal url/path to the sample data, which may not be accessible to the client
		Url string `json:"-"`
		// PublicUrl is the url that clients can use to access the sample data,
		// which may be the same as Url or may be a different url that proxies to Url. This is for
		// public bigwig files etc that
		PublicUrl string `json:"url,omitempty"`
		Tags      []Tag  `json:"tags"`
		Reads     int    `json:"reads,omitempty"`
	}

	SeqReader interface {
		BinCounts(location *dna.Location) (*SampleBinCounts, error)
	}
)

// const MAGIC_NUMBER_OFFSET_BYTES = 0
// const BIN_SIZE_OFFSET_BYTES = MAGIC_NUMBER_OFFSET_BYTES + 4
// const BIN_WIDTH_OFFSET_BYTES = BIN_SIZE_OFFSET_BYTES + 4
// const N_BINS_OFFSET_BYTES = BIN_WIDTH_OFFSET_BYTES + 4
// const BINS_OFFSET_BYTES = N_BINS_OFFSET_BYTES + 4

const (
	SampleTypeSeq          = "Seq"
	SampleTypeBigWig       = "BigWig"
	SampleTypeRemoteBigWig = "RemoteBigWig"

	//SampleTypeLocalBigWig = "BigWig"

	// TechnologiesSql = `SELECT DISTINCT
	// 	d.public_id,
	// 	g.name as genome,
	// 	a.name as assembly,
	// 	t.name as technology
	// 	FROM datasets d
	// 	JOIN assemblies a ON d.assembly_id = a.id
	// 	JOIN genomes g ON a.genome_id = g.id
	// 	JOIN technologies t ON d.technology_id = t.id
	// 	JOIN dataset_permissions dp ON d.id = dp.dataset_id
	// 	JOIN permissions p ON dp.permission_id = p.id
	// 	WHERE
	// 		<<PERMISSIONS>>
	// 		AND LOWER(a.name) = :assembly
	// 	ORDER BY
	// 		g.name,
	// 		a.name,
	// 		t.name`

)

// func (sdb *SeqDB) Genomes(permissions []string) ([]string, error) {
// 	rows, err := sdb.db.Query(DatasetsSql)

// 	if err != nil {
// 		return nil, err //fmt.Errorf("there was an error with the database query")
// 	}

// 	defer rows.Close()

// 	ret := make([]string, 0, 10)

// 	var genome string

// 	for rows.Next() {
// 		err := rows.Scan(&genome)

// 		if err != nil {
// 			return nil, err //fmt.Errorf("there was an error with the database records")
// 		}

// 		ret = append(ret, genome)
// 	}

// 	return ret, nil
// }
