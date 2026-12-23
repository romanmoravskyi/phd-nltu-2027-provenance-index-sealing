// ------------------------------------------------------------------------------
// Hand-written to match the job's Avro schema exactly: there is no Avro code generation step in this .NET
// project (AvroSerializer<T>/AvroDeserializer<T> in PhD.Flink.Test.Common.Serialization use Avro.Reflect
// and drive off _SCHEMA, not a generated specific writer). Structured like the avrogen output in
// src/tests/PhD.Flink.Test.Common/org/romanmoravskyi/phd/avro/input/SensorReadingRawData.cs
// (private backing fields + public properties + ISpecificRecord.Get/Put) for consistency.
//
// Schema: org.romanmoravskyi.phd.usecases.storageprovenance.model.SensorMetadata
// (src/jobs/episode-seal-job/src/main/avro/SensorMetadata.avsc). Field order and the embedded schema JSON
// are load-bearing: Avro.Reflect's ReflectWriter/ReflectReader walk _SCHEMA.Fields to serialize and
// deserialize, so they must stay identical to the Java job's reader schema. The schema namespace is what
// matters on the wire; the .NET namespace below is only a local convention (mirrors
// org.romanmoravskyi.phd.avro.input of the SensorReadingRawData model).
// ------------------------------------------------------------------------------
namespace org.romanmoravskyi.phd.avro.metadata
{
    using global::Avro;
    using global::Avro.Specific;

    public partial class SensorMetadata : global::Avro.Specific.ISpecificRecord
    {
        public static global::Avro.Schema _SCHEMA = global::Avro.Schema.Parse("""
            {"type":"record","name":"SensorMetadata","namespace":"org.romanmoravskyi.phd.usecases.storageprovenance.model","fields":[{"name":"sensorId","type":"string"},{"name":"sensorType","type":"string"},{"name":"manufacturer","type":"string"},{"name":"unit","type":"string"},{"name":"samplingHz","type":"double"},{"name":"calibrationOffset","type":"double"},{"name":"firmwareVersion","type":"string"},{"name":"updatedAt","type":"long"},{"name":"locationBlock","type":{"type":"record","name":"LocationBlock","fields":[{"name":"locationId","type":"string"},{"name":"locationName","type":"string"},{"name":"region","type":"string"},{"name":"facilityType","type":"string"},{"name":"geohash","type":"string"}]}}]}
            """);

        private string _sensorId = string.Empty;
        private string _sensorType = string.Empty;
        private string _manufacturer = string.Empty;
        private string _unit = string.Empty;
        private double _samplingHz;
        private double _calibrationOffset;
        private string _firmwareVersion = string.Empty;
        private long _updatedAt;
        private LocationBlock _locationBlock = new LocationBlock();

        public virtual global::Avro.Schema Schema
        {
            get
            {
                return SensorMetadata._SCHEMA;
            }
        }

        public string sensorId
        {
            get
            {
                return this._sensorId;
            }
            set
            {
                this._sensorId = value;
            }
        }

        public string sensorType
        {
            get
            {
                return this._sensorType;
            }
            set
            {
                this._sensorType = value;
            }
        }

        public string manufacturer
        {
            get
            {
                return this._manufacturer;
            }
            set
            {
                this._manufacturer = value;
            }
        }

        public string unit
        {
            get
            {
                return this._unit;
            }
            set
            {
                this._unit = value;
            }
        }

        public double samplingHz
        {
            get
            {
                return this._samplingHz;
            }
            set
            {
                this._samplingHz = value;
            }
        }

        public double calibrationOffset
        {
            get
            {
                return this._calibrationOffset;
            }
            set
            {
                this._calibrationOffset = value;
            }
        }

        public string firmwareVersion
        {
            get
            {
                return this._firmwareVersion;
            }
            set
            {
                this._firmwareVersion = value;
            }
        }

        public long updatedAt
        {
            get
            {
                return this._updatedAt;
            }
            set
            {
                this._updatedAt = value;
            }
        }

        public LocationBlock locationBlock
        {
            get
            {
                return this._locationBlock;
            }
            set
            {
                this._locationBlock = value;
            }
        }

        public virtual object Get(int fieldPos)
        {
            switch (fieldPos)
            {
            case 0: return this.sensorId;
            case 1: return this.sensorType;
            case 2: return this.manufacturer;
            case 3: return this.unit;
            case 4: return this.samplingHz;
            case 5: return this.calibrationOffset;
            case 6: return this.firmwareVersion;
            case 7: return this.updatedAt;
            case 8: return this.locationBlock;
            default: throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Get()");
            };
        }

        public virtual void Put(int fieldPos, object fieldValue)
        {
            switch (fieldPos)
            {
            case 0: this.sensorId = (System.String)fieldValue; break;
            case 1: this.sensorType = (System.String)fieldValue; break;
            case 2: this.manufacturer = (System.String)fieldValue; break;
            case 3: this.unit = (System.String)fieldValue; break;
            case 4: this.samplingHz = (System.Double)fieldValue; break;
            case 5: this.calibrationOffset = (System.Double)fieldValue; break;
            case 6: this.firmwareVersion = (System.String)fieldValue; break;
            case 7: this.updatedAt = (System.Int64)fieldValue; break;
            case 8: this.locationBlock = (LocationBlock)fieldValue; break;
            default: throw new global::Avro.AvroRuntimeException("Bad index " + fieldPos + " in Put()");
            };
        }
    }
}
