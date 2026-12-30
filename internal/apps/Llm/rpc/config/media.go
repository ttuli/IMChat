package config

// Media is disabled with an empty Sessions list. Setting either provider
// independently keeps the other modality out of the cloud.
type Media struct {
	Sessions    []string `json:",optional"`
	NatsURL     string   `json:",optional"`
	MongoURI    string   `json:",optional"`
	Workers     int      `json:",optional"`
	ImageBucket Bucket   `json:",optional"`
	AudioBucket Bucket   `json:",optional"`
	VisionModel string   `json:",optional"`
	Endpoint    string   `json:",optional"`
	SpeechModel string   `json:",optional"`
}
type Bucket struct {
	Region     string `json:",optional"`
	BucketName string `json:",optional"`
	Dir        string `json:",optional"`
}
