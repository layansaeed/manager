package sa.nrd.job.entities.beneficiary;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.hibernate.annotations.Immutable;


/**
 * This is a view for the SERVICES_ANALYTICS_TABLE with row number
 * generated at the DB level
 * */
@Entity
//@Table(name = "VW_SERVICES_ANALYTICS_TABLE_INT", schema = "ETL")
@Table(name = "BENEF_NINS" , schema = "EXT")
@Immutable
@Data
@NoArgsConstructor
@AllArgsConstructor
public class Beneficiary {
    // Row number will be unique in the view
    @Id
    @Column(name = "ROW_NUM")
    private Long rowNum;

}


