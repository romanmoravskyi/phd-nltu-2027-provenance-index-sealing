package org.romanmoravskyi.phd.usecases.adaptiveprovenance.model;

import lombok.*;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;

import java.io.Serializable;

@Setter
@Getter
@NoArgsConstructor
@AllArgsConstructor
@ToString
public class ProvenanceControlMessage implements Serializable {
    private ProvenanceLevel provenanceMode;
}
