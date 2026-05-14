package sa.nrd.job.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;
import sa.nrd.job.entities.beneficiary.Beneficiary;

@Repository
public interface BeneficiaryRepository extends JpaRepository<Beneficiary, Long> {
 /*   @Query("SELECT new sa.nrd.job.entities.beneficiary.Beneficiary (b.nin) "
            "FROM Beneficiary b WHERE b.rowNum BETWEEN :start AND :end ORDER BY b.nin ASC")
    Page<Beneficiary> findBeneficiaries(Pageable pageable , Long start , Long end);

*/

}
