package org.romanmoravskyi.phd.provenance.tuple;

import lombok.*;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;

import java.util.Objects;

@Setter
@Getter
@NoArgsConstructor
@AllArgsConstructor
@ToString
public class BaseTuple implements TimestampedTuple {

    protected long timestamp;
    protected long stimulus;
    protected String key;
    protected ProvenanceLevel provenanceLevel;

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }

        if (o == null || getClass() != o.getClass()) {
            return false;
        }

        BaseTuple baseTuple = (BaseTuple) o;

        return timestamp == baseTuple.getTimestamp()
                && stimulus == baseTuple.getStimulus()
                && Objects.equals(key, baseTuple.getKey());
    }

    @Override
    public int hashCode() {
        return Objects.hash(timestamp, stimulus, key);
    }
}
